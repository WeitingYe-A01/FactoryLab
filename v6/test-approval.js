const {post}=require('./network'),assert=require('node:assert/strict')
const stats=async()=>await(await fetch('http://127.0.0.1:19100/stats')).json()
async function test(){
 assert.equal((await post(0,'/start',{mode:'manual'})).status,200)
 const seen=new Set()
 for(let i=0;i<180;i++){
 await new Promise(r=>setTimeout(r,150))
 const s=await stats()
 if(!s.busy){assert.equal(s.state,'finished');assert.equal(seen.size,5);console.log(s.run,s.audit);return}
 for(const x of s.cases){
 if(seen.has(x.parent)||x.action)continue
 const b={run:s.run,parent:x.parent,action:x.sn===3?'retest':x.round===2?'scrap':'rework',who:'SIM-02',reason:'并发测试'}
 const submit=obj=>post(0,'/decision',obj).then(r=>r.status)
 assert.equal(await submit({...b,reason:' '}),409)
 if(x.round===2)assert.equal(await submit({...b,action:'rework'}),409)
 const codes=await Promise.all(Array.from({length:100},()=>submit(b)))
 assert.equal(codes.filter(c=>c===200).length,1)
 assert.equal(codes.filter(c=>c===409).length,99)
 seen.add(x.parent)
 }
 }
 throw Error('timeout')
}
test()
