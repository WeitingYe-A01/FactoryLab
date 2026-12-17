const {post}=require('./net'),assert=require('node:assert/strict')
async function verify(){
 const act=(action,id)=>post(0,'/demo',{action,id})
 const initial=await act('view')
 assert.equal(initial.items.length,0,'演练台有数据，请保留现场')
 for(const [ids,high] of [[[3,5,1],1],[[2],3],[[4],5]]){
 for(const id of ids)await act('send',id)
 const x=await act('apply')
 assert.equal(x.items.filter(r=>r.status==='COMPLETED').length,high)
 }
 for(const id of [11,12,13])await act('kit',id)
 await act('apply')
 assert.equal((await act('kit',14)).items.at(-1).status,'READY')
 assert.equal((await act('apply')).items.at(-1).status,'COMPLETED')
 await act('reset')
 console.log('OK')
}
verify()
