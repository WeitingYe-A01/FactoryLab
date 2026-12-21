'use strict'
const assert=require('node:assert/strict')
const {tx,fs}=require('./net')
const {digest}=require('./inbox')
module.exports=async function advanced({run,d,q,old,next,edges,cut,call,deliver,stages,verify,restart}){
 d.exec(`create table policy(id primary key,kind,value,pkg);
 create table decision(sn primary key,input,candidates,winner);
 create table withdrawal(g,pkg,tick,primary key(g,pkg));
 create table grants(g,epoch,body,primary key(g,epoch));`)
 const trace={run,decisions:[],blocked:[],migration:[],offline:[]}
 async function blocked(name,fn,pattern){
   await assert.rejects(async()=>fn(),pattern)
   trace.blocked.push(name)
 }
 function unit(mode,n){
   return {sn:mode+'-'+n,mode,num:n,serial:n,order:'MO001',lot:'L001',start:cut}
 }
 function register(u,p){
   const b={...u,pkg:p.id,hash:digest(p)}
   q('insert into binding values(?,?,?,?)').run(u.sn,u.mode,p.id,JSON.stringify(b))
   return b
 }
 const add=(...r)=>q('insert into policy values(?,?,?,?)').run(...r)
 add('T','time',cut,old.id)
 add('O','order','MO002',next.id)
 add('L','lot','L002',old.id)
 add('S','sn','rules-604',next.id)
 add('H','stop','L003',null)
 add('S2','sn','rules-605',old.id)
 add('S3','sn','rules-605',next.id)
 add('S4','sn','rules-606',next.id)
 function decide(u){
   return tx(d,()=>{
     const prior=q('select body from binding where sn=?').get(u.sn)
     if(prior)return JSON.parse(prior.body)
     const list=q(`select *,case kind when 'stop' then 5 when 'sn' then 4
       when 'lot' then 3 when 'order' then 2 else 1 end priority
       from policy where kind='time' and value<=? or kind='order' and value=?
       or kind in ('lot','stop') and value=? or kind='sn' and value=?
       order by priority desc,id`).all(u.start,u.order,u.lot,u.sn)
     const best=list.filter(r=>r.priority===list[0].priority)
     const reason=!best.length?'NO_RULE':best[0].kind==='stop'?'STOP':
       new Set(best.map(r=>r.pkg)).size!==1?'CONFLICT':null
     const winner=reason||best[0].id
     q('insert into decision values(?,?,?,?)').run(u.sn,JSON.stringify(u),JSON.stringify(list),winner)
     trace.decisions.push({sn:u.sn,matches:list.map(r=>r.id),winner})
     if(reason){
       q('insert into hold values(?,?)').run(u.sn,reason)
       return null
     }
     const pkg=best[0].pkg
     if(q('select count(*) n from prepared where pkg=?').get(pkg).n!==5)throw Error('not ready')
     return register(u,JSON.parse(q('select body from packages where id=?').get(pkg).body))
   })
 }
 const rules=[]
 for(let i=1;i<=7;i++){
   const b=decide({...unit('rules',600+i),order:i===1?'MO001':'MO002',
      lot:i===6?'L003':i>=3?'L002':'L001',start:i===7?cut-1:cut,...(i===7?{lot:'L001',order:'MO001'}:{})})
   assert.equal(b?.pkg,[old.id,next.id,old.id,next.id,undefined,undefined,undefined][i-1])
   if(b)rules.push(b)
 }
 assert.deepEqual(trace.decisions.map(r=>r.winner),['T','O','L','S','CONFLICT','STOP','NO_RULE'])
 const [a,b]=[701,702].map(n=>register(unit('migration',n),old))
 const leased=[801,802,803,804,805,806].map(n=>register(unit('lease',n),old))
 for(const g of edges)await call(g,'bind',{jobs:[...rules,a,b,...leased]})
 await blocked('ambiguous SN denied',()=>call(1,'execute',{jobs:[{...unit('rules',605),pkg:old.id,hash:digest(old)}],step:1}),/unbound/)
 await deliver(await stages(rules,[1,2,3,4,5,6]))

 // Freeze all five first. Local Outbox includes even results still in transit.
 const earlier=await stages([a,b],[1,2])
 await deliver(await stages([b],[3]))
 async function plan(job,approval){
   if(!approval)throw Error('approval required')
   const sn=job.sn,steps=[]
   for(const g of edges)steps.push(...await call(g,'freeze',{sn}))
   if(steps.sort().join(',')!=='1,2'){
     q('insert into hold values(?,?)').run(sn,'INCOMPATIBLE')
     throw Error('incompatible')
   }
   const target={...job,pkg:next.id,hash:digest(next)}
   q("insert into migration values(?,?,?,2,?,'INSTALLING')").run(sn,JSON.stringify(job),JSON.stringify(target),approval)
 }
 async function resume(sn,interrupt=false){
   const m=q('select * from migration where sn=?').get(sn)
   const target=JSON.parse(m.newBody),args={sn,target,approval:m.approval}
   if(m.state==='INSTALLING'){
     for(const g of edges){
       await call(g,'install',args)
       if(interrupt&&g===3)return
     }
     tx(d,()=>{
       assert.equal(q('update binding set pkg=?,body=? where sn=? and body=?').run(target.pkg,m.newBody,sn,m.oldBody).changes,1)
       q("update migration set state='RELEASING' where sn=?").run(sn)
     })
   }
   for(const g of edges)await call(g,'release',args)
   q("update migration set state='DONE' where sn=?").run(sn)
   return target
 }
 await blocked('unapproved migration',()=>plan(a,''),/approval/)
 await blocked('old bearing already used',()=>plan(b,'ECN-02'),/incompatible/)
 await blocked('frozen assembly',()=>stages([b],[4]),/frozen/)
 await plan(a,'ECN-01')
 await resume(a.sn,true)
 await restart(3)
 const moved={...a,pkg:next.id,hash:digest(next)}
 await blocked('installed but not released after restart',()=>stages([moved],[3]),/frozen/)
 await blocked('old gateway during partial install',()=>stages([a],[4]),/frozen/)
 assert.deepEqual(await resume(a.sn),moved)
 await blocked('stale version after release',()=>stages([a],[3]),/binding conflict/)
 await deliver(await stages([moved],[3,4,5,6]))
 assert.equal(q("select count(*) n from inbox where status='WAITING'").get().n,3)
 await deliver(earlier)
 trace.migration=q('select step,pkg from result where sn=? order by step').all(a.sn)
 assert.deepEqual(trace.migration.map(x=>x.pkg),[old.id,old.id,...Array(4).fill(next.id)])
 assert.equal(q('select count(*) n from result where sn=?').get(b.sn).n,3)

 // Simulated outage blocks control-plane messages and uploads. No external clocks.
 const sim=(tick,offline=true)=>call(1,'simulate',{tick,offline})
 const reconcile=()=>call(1,'reconcile',{revocations:q('select pkg from withdrawal where g=1').all().map(r=>({id:r.pkg,mode:'lease'}))})
 const work=job=>call(1,'execute',{jobs:[job],step:1})
 const grant=async(epoch,expires,quota)=>{
   const body={b:leased[0],epoch,expires,quota}
   await call(1,'grant',body)
   q('insert or ignore into grants values(1,?,?)').run(epoch,JSON.stringify(body))
 }
 await blocked('no lease',()=>work(leased[0]),/expired/)
 await grant(1,10,2)
 await sim(1)
 await work(leased[0])
 await restart(1)
 await blocked('offline renew',()=>grant(2,20,4),/offline/)
 await work(leased[0]) // same command, no extra quota
 await work(leased[1])
 await blocked('quota after restart',()=>work(leased[2]),/quota/)
 await sim(2,false)
 await blocked('pending reconciliation',()=>work(leased[2]),/sync required/)
 await reconcile()
 await grant(1,10,2)
 await sim(3)
 await blocked('duplicate grant cannot reset quota',()=>work(leased[2]),/quota/)
 await sim(4,false)
 await reconcile()
 await grant(2,12,4)
 await blocked('stale grant',()=>grant(1,10,2),/invalid lease/)
 await sim(6)
 q('insert into withdrawal values(1,?,6)').run(old.id)
 await blocked('revocation unreachable',()=>call(1,'revoke',{mode:'lease',id:old.id}),/offline/)
 await sim(11)
 await work(leased[2])
 await sim(12)
 await blocked('exact expiry',()=>work(leased[3]),/expired/)
 await restart(1)
 await blocked('clock rollback',()=>sim(11),/clock rollback/)
 await blocked('expiry after restart',()=>work(leased[3]),/expired/)
 await sim(13,false)
 await blocked('reconnect before withdrawal sync',()=>work(leased[3]),/sync required/)
 await reconcile()
 await blocked('revoked grant',()=>grant(3,18,4),/revoked/)
 await blocked('revoked production',()=>work(leased[3]),/revoked/)
 const backlog=await call(1,'resend')
 assert.equal(backlog.length,3)
 await deliver([backlog])
 for(const {body} of q("select body from result where sn like 'lease-%' order by id").all()){
   const x=JSON.parse(body)
   const review=!!q("select 1 from hold where sn=? and reason='OFFLINE_REVIEW'").get(x.sn)
   trace.offline.push({sn:x.sn,tick:x.tick,epoch:x.leaseEpoch,review})
 }
 assert.deepEqual(trace.offline.map(x=>x.review),[false,false,true])
 for(const g of edges)assert.deepEqual(await call(g,'pending'),[])
 trace.holds=q('select * from hold order by sn').all()
 const events=q('select e.body,r.body projected from event_store e join applied a on e.id=a.id join result r on r.id=e.id').all()
 for(const r of events){verify(JSON.parse(r.body));assert.equal(r.body,r.projected)}
 assert.equal(events.length,34)
 for(const t of ['inbox','event_store','result','applied'])assert.equal(q('select count(*) n from '+t).get().n,events.length)
 assert.equal(q('select count(*) n from issue').get().n,0)
 assert.equal(q('pragma integrity_check').get().integrity_check,'ok')
 trace.events=events.length
 fs.mkdirSync('results',{recursive:true})
 fs.writeFileSync('results/advanced.json',JSON.stringify(trace,null,2)+'\n')
 console.log(trace)
}
