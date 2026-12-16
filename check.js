const {post,fs,db}=require('./common'),assert=require('node:assert/strict')
;(async()=>{
const file=fs.readdirSync('data').find(f=>f.endsWith('.json'))
const {ledger}=JSON.parse(fs.readFileSync('data/'+file))
for(const id of [1,2,3]){
 const d=db('line'+id),r=d.prepare('SELECT * FROM ranges WHERE cur<=hi ORDER BY lo').all()
 assert.equal(r.length,2)
 const body={id,token:r[0].token}
 const a=await post(0,'/range',body)
 assert.deepEqual(a,await post(0,'/range',body));assert.equal(a.lo,r[0].lo)
 const [,eid,reading,sn]=ledger.find(x=>x[0]===id&&x[3])
 assert.deepEqual(await post(id,'/event',{eid,reading}),{status:200,eid,sn,replay:true})
 assert.equal((await post(id,'/event',{eid,reading:'99.999999'})).status,409)
 const sample={eid:'L'+id+'-test-'+crypto.randomUUID(),reading:'12.345670'}
 const pair=await Promise.all([post(id,'/event',sample),post(id,'/event',sample)])
 assert.equal(pair[0].sn,r[0].cur);assert.equal(pair[1].sn,pair[0].sn);assert.equal(pair.filter(x=>x.replay).length,1)
 console.log('PASS',id,sn,r[0].cur,r[1].lo)
 d.close()
}
})()
