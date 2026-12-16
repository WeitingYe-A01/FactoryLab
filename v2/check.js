const {post,db,fs}=require('./common'),{open,pack,sample,hash}=require('./rules'),assert=require('node:assert/strict')
const vm=require('node:vm'),base='http://127.0.0.1:18600'
;(async()=>{
 const state=await(await fetch(base+'/stats')).json()
 assert(!state.busy);const v=state.version
 const source=open(),file=state.history.find(x=>x.v===v&&x.state==='finished')
 const {ledger}=JSON.parse(fs.readFileSync('data/'+file.run+'.json'))
 for(const i of [1,2,3]){
 const d=db('line'+i),p=pack(source,v,i)
 assert.equal(state.lines[i].v,v)
 assert.equal(hash(d.prepare('select body from packages join live using(v)').get().body),p.digest)
 const ranges=d.prepare('select * from ranges where cur<=hi order by lo').all()
 assert.equal(ranges.length,2)
 const grant=await post(0,'/range',{id:i,token:ranges[0].token})
 assert.equal(grant.lo,ranges[0].lo)
 const [,eid,reading,sn,point,decision]=ledger.find(x=>x[0]===i)
 const b={eid,reading,point,mode:'C',v,digest:p.digest}
 for(const mode of ['A','B','C']){
 const a=await post(i,'/event',{...b,mode})
 assert(a.replay);assert.equal(a.sn,sn);assert.equal(a.decision,decision)
 }
 for(const diff of [{reading:'99.000000'},{point:49},{digest:'bad'},{v:3-v}])assert.equal((await post(i,'/event',{...b,...diff})).status,409)
 const event={...b,eid:'L'+i+'-check-'+crypto.randomUUID(),...sample(i-1)}
 const pair=await Promise.all([post(i,'/event',event),post(i,'/event',event)])
 assert(pair.every(a=>a.sn===ranges[0].cur));assert.equal(pair.filter(a=>a.replay).length,1)
 console.log('PASS',i,v,sn,ranges[0].cur,p.digest.slice(0,10))
 }
 const html=await(await fetch(base)).text(),elements={}
 const context={document:{getElementById:id=>{assert(html.includes('id="'+id+'"'));return elements[id]??={setAttribute(){}}}},fetch:url=>fetch(base+url),setInterval(){}}
 vm.runInNewContext(html.split('<script>')[1].split('</script>')[0],context)
 await context.refresh()
 assert.equal(elements.go.disabled,false);assert.match(elements.history.innerHTML,/V2|V1/)
 console.log(elements.active.textContent,state.history.length)
})()
