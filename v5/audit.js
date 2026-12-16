const {db}=require('./common'),{sign}=require('./shared'),assert=require('node:assert/strict')
const run=process.argv[2];assert(/^[0-9a-f-]{36}$/.test(run))
const center=db(run+'/central'),{max,secret}=center.prepare('select * from config').get()
const counters=[],trace=[]
const check=d=>assert.equal(d.prepare('pragma integrity_check').get().integrity_check,'ok')
check(center)
const all=[1,2,3].map(i=>{
 const d=db(run+'/gw'+i),dev=db(run+'/device'+i)
 check(d);check(dev)
 const counts=Object.fromEntries(d.prepare('select * from counters').all().map(x=>[x.name,x.n]))
 counters.push(counts)
 assert.equal(center.prepare('select last from progress where stage=?').get(i).last,max)
 for(const [conn,t] of [[dev,'applied'],[d,'jobs'],[d,'outbox']])assert.equal(conn.prepare('select count(*) n from '+t).get().n,max)
 return {d,dev}
})
assert.equal(all[0].d.prepare('select next from config').get().next,max+1)
assert.equal(center.prepare('select count(*) n from current where rev=3').get().n,max)
assert.equal(center.prepare('select count(*) n from history').get().n,max*3)
let ng=0
for(let sn=1;sn<=max;sn++){
 let before=12345100+sn*7919%50001-25000,proof='seed',outcome
 for(let i=1;i<=3;i++){
 const {d,dev}=all[i-1],j=d.prepare('select * from jobs where sn=?').get(sn)
 assert.equal(j.state,i===3?'finished':'released')
 const h=center.prepare('select * from history where sn=? and stage=?').get(sn,i)
 const o=d.prepare('select * from outbox where seq=?').get(h.seq)
 assert.equal(o.sent,1);assert.equal(o.body,h.body);assert.equal(j.body,h.body)
 const r=dev.prepare('select * from applied where sn=?').get(sn),e=JSON.parse(h.body)
 const cap=[0,4000,12000,0][i],after=12345100+Math.sign(before-12345100)*Math.max(0,Math.abs(before-12345100)-cap)
 outcome=i<3?'processed':Math.abs(after-12345100)<=6500?'OK':'NG'
 assert.deepEqual([r.before,r.after,r.attempts,r.target],[before,after,1,12345100])
 assert.deepEqual([e.sn,e.stage,e.rev,e.before,e.after,e.proof,e.outcome],[sn,i,i,before,after,proof,outcome])
 if(sn===12)trace.push({sn,i,before,after,outcome})
 before=after;proof=sign(e,secret)
 }
 const c=center.prepare('select * from current where sn=?').get(sn)
 assert.equal(c.actual,before);assert.equal(c.outcome,outcome);if(outcome==='NG')ng++
}
assert(counters[1].timeout>=1&&counters[1].recoveredByRead>=3&&counters[2].replayedTransfer>=1)
console.log(JSON.stringify({pieces:max,events:max*3,ok:max-ng,ng,missing:0,duplicateActions:0,counters,trace}))
