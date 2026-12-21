'use strict'
const {db,tx,post,fs}=require('./net')
const {engine,digest}=require('./inbox')
const {fork}=require('node:child_process')
const {once}=require('node:events')
const {randomUUID}=require('node:crypto')
const assert=require('node:assert/strict')
const redis=require('./redis')
const run=randomUUID(),token=randomUUID(),edges=[1,2,3,4,5],children={}
fs.mkdirSync('data/'+run)
const d=db(run+'/hub'),q=s=>d.prepare(s)
const old={id:'PKG-001',bom:12,version:7,route:[1,2,3,4,6],bearing:'A001',screws:8,torque:15,tolerance:50}
const next={id:'PKG-002',bom:13,version:8,route:[1,2,3,4,5,6],bearing:'A002',screws:10,torque:18,tolerance:30}
const cut=Date.parse('2026-12-20T14:00:00+08:00')
const modes=['order','lot','sn','time','emergency']
d.exec(`create table packages(id primary key,hash,body);
create table prepared(pkg,g,primary key(pkg,g));
create table rule(mode primary key,condition,active default 0);
create table binding(sn primary key,mode,pkg,body);
create table hold(sn primary key,reason);
create table migration(sn primary key,oldBody,newBody,boundary,approval,state);
create table result(id integer primary key,sn,step,pkg,body,unique(sn,step));
create trigger freeze before update on packages begin select raise(abort,'immutable');end;
create trigger keep before delete on packages begin select raise(abort,'immutable');end;`)
const conditions={order:{order:'MO002'},lot:{lot:'L002'},sn:{min:51},time:{from:cut},emergency:{all:true}}
for(const mode of modes)q('insert into rule(mode,condition) values(?,?)').run(mode,JSON.stringify(conditions[mode]))
function activate(mode){
 tx(d,()=>{
   if(q('select count(*) n from prepared where pkg=?').get(next.id).n!==5)throw Error('not ready')
   q('update rule set active=1 where mode=?').run(mode)
 })
}
function unit(mode,i){
 return {mode,num:100*modes.indexOf(mode)+i,sn:mode+'-'+String(i).padStart(3,'0'),serial:i,
   order:mode==='order'&&i>=61?'MO002':'MO001',lot:mode==='lot'&&i>=71?'L002':'L001',
   start:cut+(i-(mode==='time'?55:41))*1000}
}
function bind(u){
 const prior=q('select body from binding where sn=?').get(u.sn)
 if(prior)return JSON.parse(prior.body)
 const rule=q('select * from rule where mode=?').get(u.mode)
 const r=JSON.parse(rule.condition)
 const use=rule.active&&(r.all||u.order===r.order||u.lot===r.lot||u.serial>=r.min||u.start>=r.from)
 const pkg=use?next.id:old.id
 const b={...u,pkg,hash:q('select hash from packages where id=?').get(pkg).hash}
 q('insert into binding values(?,?,?,?)').run(u.sn,u.mode,pkg,JSON.stringify(b))
 return b
}
function verify(x){
 const m=q('select * from migration where sn=?').get(x.sn)
 const b=JSON.parse(m&&x.step<=m.boundary?m.oldBody:q('select body from binding where sn=?').get(x.sn).body)
 const p=JSON.parse(q('select body from packages where id=?').get(b.pkg).body)
 for(const k in b)assert.equal(b[k],x[k])
 assert.equal(digest(p),x.hash)
 assert.equal(x.bom,p.bom)
 assert.equal(x.routeVersion,p.version)
 assert.ok(p.route.includes(x.step))
 if(x.step===3)assert.equal(x.bearing,p.bearing)
 if(x.step===4){assert.equal(x.torque,p.torque);assert.equal(x.screws,p.screws)}
 if(x.step===5)assert.equal(x.balance,'OK')
 if(x.step===6)assert.equal(x.result,x.um>=12500-p.tolerance&&x.um<=12500+p.tolerance?'OK':'NG')
}
const box=engine(d,'C',(x,row)=>{
 verify(x)
 assert.equal(row.id,x.num*10+x.step)
 q('insert into result values(?,?,?,?,?)').run(row.id,x.sn,x.step,x.pkg,JSON.stringify(x))
 if(x.mode==='lease'&&q('select 1 from withdrawal where g=? and pkg=? and tick<=?').get(row.g,x.pkg,x.tick))
   q("insert or ignore into hold values(?,'OFFLINE_REVIEW')").run(x.sn)
},require('./variant')('E'))
async function launch(g){
 const w=children[g]=fork('./edge.js',[run,String(g),token],{windowsHide:true})
 await Promise.race([once(w,'message'),once(w,'exit').then(()=>{throw Error('gateway '+g+' exited')})])
}
async function call(g,path,data={}){
 const a=await post(g,'/'+path,{token,...data})
 if(a.status!==200)throw Error(a.error||'gateway unavailable '+g)
 return a.rows
}
async function publish(p){
 q('insert into packages values(?,?,?)').run(p.id,digest(p),JSON.stringify(p))
 const stored=q('select * from packages where id=?').get(p.id)
 await redis('SET',run+':'+p.id,stored.body)
}
async function prepare(p,g){
 await call(g,'prepare',{id:p.id,hash:digest(p)})
 q('insert or ignore into prepared values(?,?)').run(p.id,g)
}
let duplicates=0
async function deliver(events){
 // Reverse upload order deliberately. The physical stage order stays unchanged.
 for(const group of events.reverse()){
   if(!group.length)continue
   assert.ok(box.accept(group).every(x=>x==='RECEIVED'))
   if(group[0].g===4){
     assert.equal(box.accept([group[0]])[0],'DUPLICATE')
     duplicates++
   }
   await call(group[0].g,'ack',{ids:group.map(x=>x.id)})
 }
 while(box.drain(256)){}
}
async function stages(jobs,steps){
 const groups=[]
 for(const step of steps){
   const list=step===5?jobs.filter(x=>x.pkg===next.id):jobs
   if(list.length)groups.push(await call(Math.min(step,5),'execute',{jobs:list,step}))
 }
 return groups
}
async function main(){
 await Promise.all(edges.map(launch))
 await publish(old)
 for(const g of edges)await prepare(old,g)
 const started=tx(d,()=>modes.flatMap(mode=>Array.from({length:40},(_,i)=>bind(unit(mode,i+1)))))
 await assert.rejects(call(4,'execute',{jobs:[started[0]],step:4}),/unbound/)
 for(const g of edges)await call(g,'bind',{jobs:started})
 const done=started.filter(b=>b.serial<=20),wip=started.filter(b=>b.serial>20)
 await deliver(await stages(done,[1,2,3,4,6]))
 const delayed=await stages(wip,[1,2,3])
 await publish(next)
 await assert.rejects(call(5,'prepare',{id:next.id,hash:'bad'}),/checksum/)
 for(const g of [1,2,3,4])await prepare(next,g)
 assert.throws(()=>activate('order'),/not ready/)
 await prepare(next,5)
 for(const mode of modes)activate(mode)
 // Retain prior results. Isolate finished units for review and freeze incomplete units.
 tx(d,()=>{for(const b of started.filter(b=>b.mode==='emergency'))
   q('insert into hold values(?,?)').run(b.sn,b.serial<=20?'REVIEW':'FROZEN')})
 for(const g of edges)await call(g,'revoke',{id:old.id,mode:'emergency'})
 const held=wip.find(b=>b.mode==='emergency')
 const released=wip.filter(b=>b.mode!=='emergency')
 const fresh=tx(d,()=>modes.flatMap(mode=>Array.from({length:60},(_,i)=>bind(unit(mode,i+41)))))
 for(const g of edges)await call(g,'bind',{jobs:fresh})
 await assert.rejects(call(4,'execute',{jobs:[{...released[0],pkg:next.id,hash:digest(next)}],step:4}),/binding conflict/)
 assert.deepEqual(bind({...released[0],start:cut+99999}),released[0])
 await assert.rejects(call(3,'execute',{jobs:[{...released[0],pkg:next.id,hash:digest(next)}],step:3}),/binding conflict/)
 await deliver(await stages(released,[4,6]))
 assert.equal(q("select count(*) n from inbox where status='WAITING'").get().n,160)
 await deliver(delayed)
 await deliver(await stages(fresh.filter(b=>b.mode!=='emergency'),[1,2,3,4,5,6]))

 await assert.rejects(call(4,'execute',{jobs:[held],step:4}),/revoked/)
 const exit=once(children[4],'exit')
 children[4].kill()
 await exit
 await launch(4)
 await assert.rejects(call(4,'execute',{jobs:[held],step:4}),/revoked/)
 await deliver(await stages(fresh.filter(b=>b.mode==='emergency'),[1,2,3,4,5,6]))
 for(const g of edges)assert.deepEqual(await call(g,'pending'),[])
 const summary=[]
 for(const [j,mode] of modes.entries()){
   const stats={mode,old:0,new:0,review:0,frozen:0,ok:0,ng:0,events:0}
   for(let i=1;i<=100;i++){
     const sn=unit(mode,i).sn
     const use=i>=[61,71,51,55,41][j]
     const frozen=j===4&&i>20&&i<=40
     const rs=q('select * from result where sn=? order by step').all(sn)
     assert.deepEqual(rs.map(x=>x.step),frozen?[1,2,3]:use?[1,2,3,4,5,6]:[1,2,3,4,6])
     assert.ok(rs.every(x=>x.pkg===(use?next.id:old.id)))
     stats[use?'new':'old']++
     stats.events+=rs.length
     const h=q('select reason from hold where sn=?').get(sn)
     assert.equal(h?.reason,j===4&&i<=40?frozen?'FROZEN':'REVIEW':undefined)
     if(h)stats[frozen?'frozen':'review']++
     if(!frozen){
       const outcome=JSON.parse(rs.at(-1).body).result
       assert.equal(outcome,i%5<=(use?1:3)?'OK':'NG')
       stats[outcome.toLowerCase()]++
     }
   }
   summary.push(stats)
 }
 const count=summary.reduce((n,x)=>n+x.events,0)
 for(const t of ['event_store','inbox','applied','result','history'])assert.equal(q('select count(*) n from '+t).get().n,count)
 assert.equal(q("select count(*) n from inbox where status!='COMPLETED'").get().n,0)
 assert.equal(q('select count(*) n from issue').get().n,0)
 for(const r of q('select e.body source,r.body target from event_store e join applied a on e.id=a.id join result r on r.id=a.id').all()){
    verify(JSON.parse(r.source))
    assert.equal(r.source,r.target)
 }
 assert.equal(q('pragma integrity_check').get().integrity_check,'ok')
 console.table(summary)
 console.log({count,duplicates,run})
 fs.mkdirSync('results',{recursive:true})
 fs.writeFileSync('results/switch.json',JSON.stringify({run,summary,count,duplicates,waitingBeforeLateUpload:160,checks:['package digest','missing readiness','binding conflict','revocation after gateway restart','late dependencies','outbox drained','per-SN route and outcome','history comparison','integrity_check']},null,2)+'\n')
}
let cache
;(async()=>{
 try{
   cache=await require('./cache').start()
   if(process.argv.includes('--advanced')){
     await Promise.all(edges.map(launch))
     for(const p of [old,next]){
       await publish(p)
       for(const g of edges)await prepare(p,g)
     }
     await require('./advanced')({run,d,q,old,next,edges,cut,call,deliver,stages,verify,
       restart:async g=>{
         const stopped=once(children[g],'exit')
         children[g].kill()
         await stopped
         await launch(g)
       }})
   }else await main()
 }
 finally{
   for(const w of Object.values(children))if(w.exitCode===null)w.kill()
   if(cache)cache.kill()
   d.close()
 }
})().then(()=>process.exit(),e=>{console.error(e);process.exit(1)})
