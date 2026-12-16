const {db}=require('./common'),{id,raw}=require('./model'),assert=require('node:assert/strict')
const run=process.argv[2]
assert(/^[0-9a-f-]{36}$/.test(run))
function open(name){
 const d=db(run+'/'+name)
 assert.equal(d.prepare('pragma integrity_check').get().integrity_check,'ok')
 return d
}
const center=open('central'),gateways=[null,...[1,2,3].map(i=>open('gw'+i))],devices=[null,...[1,2,3,4,5,6].map(i=>open('device'+i))]
const traces={},metrics=[],denied={}
let executions=0,firstOK=0,packed=0,scrap=0,rework=0,retest=0
function count(d,table){return d.prepare('select count(*) n from '+table).get().n}
for(let sn=1;sn<=100;sn++){
 const type=sn%10,trace=traces[sn]=[]
 let parent=0,input=raw(sn)
 function step(op,round){
 const key=id(sn,round,op),d=gateways[Math.ceil(op/2)]
 const j=d.prepare('select * from jobs where id=?').get(key)
 assert(j,'missing task '+key)
 assert.deepEqual([j.sn,j.round,j.op,j.input,j.parent],[sn,round,op,input,parent])
 assert.equal(d.prepare('select sn from arrivals where id=?').get(key).sn,sn)
 const limit=[0,0,4000,8000,6000,0,0][op]
 const after=12345000+Math.max(0,input-12345000-limit)
 const outcome=op===5?((round===0&&[1,2,3].includes(type))||type===2?'NG':'OK'):'DONE'
 assert.equal(j.output,after);assert.equal(j.result,outcome)
 const device=devices[op].prepare('select * from applied where sn=?').get(Math.floor(key/10))
 assert.deepEqual([device.before,device.after,device.attempts,device.target],[input,after,1,12345000])
 const r=d.prepare('select * from outbox where id=?').get(key)
 assert.equal(r.sent,1)
 const h=JSON.parse(center.prepare('select body from history where id=?').get(key).body)
 assert.deepEqual(h,{id:key,sn,op,round,input,output:after,result:outcome,sent:0})
 if(op===5&&outcome==='NG'){
 const action=round===2?'scrap':type===3?'retest':'rework'
 assert.equal(j.state,{scrap:'scrap',rework:'released',retest:'retested'}[action])
 const decision=d.prepare('select * from decisions where parent=?').get(key)
 assert.equal(decision.action,action)
 assert.equal(center.prepare('select action from approvals where parent=?').get(key).action,action)
 if(action!=='scrap'){
 const k=action==='rework'?4:5
 assert.equal(gateways[Math.ceil(k/2)].prepare('select id from consumed where token=?').get(decision.token).id,id(sn,round+1,k))
 if(k===4)rework++;else retest++
 }else scrap++
 }else assert.equal(j.state,op===6?'finished':op%2?'local':'released')
 if(op===6)packed++
 if(op===5&&round===0&&outcome==='OK')firstOK++
 trace.push({id:key,op,round,input,after,outcome})
 input=after;parent=key;executions++
 }
 for(let op=1;op<=5;op++)step(op,0)
 if(type===1||type===2){step(4,1);step(5,1)}
 if(type===3)step(5,1)
 if(type===2){step(4,2);step(5,2)}
 else step(6,[1,3].includes(type)?1:0)
}
assert.equal(count(center,'history'),executions)
assert.equal(count(center,'approvals'),50)
for(const table of ['outbox','arrivals','jobs'])assert.equal(gateways.slice(1).reduce((a,d)=>a+count(d,table),0),executions)
assert.equal(devices.slice(1).reduce((a,d)=>a+count(d,'applied'),0),executions)
for(const d of gateways.slice(1)){
 metrics.push(Object.fromEntries(d.prepare('select name,n from metrics').all().map(x=>[x.name,x.n])))
 for(const {reason,n} of d.prepare('select reason,count(*) n from refusals group by reason').all())denied[reason]=(denied[reason]||0)+n
}
assert(metrics.every(x=>x.lostNotice>=1&&x.sweep>0))
assert(metrics[0].full>0&&metrics[0].ackRecovered>0&&metrics[1].boot===2&&metrics[1].readback>=2)
assert.deepEqual([firstOK,packed,scrap,rework,retest],[70,90,10,30,10])
require("node:fs").writeFileSync("data/"+run+"/traces.json",JSON.stringify(traces))
console.log(JSON.stringify({firstOK,packed,scrap,rework,retest,executions,metrics,denied,examples:[1,2,3,7].map(sn=>traces[sn])}))
