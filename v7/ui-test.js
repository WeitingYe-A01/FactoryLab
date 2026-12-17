const {post}=require('./net'),assert=require('node:assert/strict'),{pause}=require('./cache')
const stats=async()=>await(await fetch('http://127.0.0.1:19200/stats')).json()
async function test(){
 const batch=(await stats()).history.find(x=>x.n===100000)
 if(batch){
 const view=await post(0,'/inspect',{run:batch.run,i:41,part:108})
 assert.equal(view.parts.length,12);assert.equal(view.current.length,10);assert.deepEqual(view.reverse,[100,101])
 console.log(view.recall.totals)
 }
 assert.equal((await post(0,'/start',{n:100,mode:'C',profile:'manual'})).status,200)
 let fired=false,approved=false
 for(let j=0;j<400;j++){
 await pause(200)
 const s=await stats()
 const act=async action=>assert.equal((await post(0,'/action',{run:s.run,action,reason:'SIM-07 振动超限，批准更换前轴承'})).status,200)
 if(!fired&&s.state==='running'&&s.edges[4]?.done>=10){
 fired=true
 for(const action of ['loss','ack','duplicate','wrong','device','pause','freeze','release','resume']){await act(action);await pause(140)}
 }
 if(!approved&&s.edges[4]?.review){await act('approve');approved=true}
 if(!s.busy){
 console.log(s.run,s.state,s.log,s.error)
 assert.equal(s.state,'finished')
 const row=await post(0,'/inspect',{run:s.run,i:5})
 assert(row.history.find(x=>x.s===6).approval.includes('SIM-07'))
 assert(approved&&fired)
 return
 }
 }
 throw Error('timeout')
}
test()
