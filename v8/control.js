'use strict'
// All changes run in the gateway's local SQLite transaction.
module.exports=function controls(d,g){
 const q=sql=>d.prepare(sql)
 d.exec(`create table if not exists simulation(id primary key,tick,offline,reconnecting);
 insert or ignore into simulation values(1,0,0,0);
 create table if not exists lease(scope primary key,epoch,expires,quota,used,body);
 create table if not exists barrier(sn primary key,state,original,target);`)
 const clock=()=>q('select * from simulation where id=1').get()
 const scope=b=>JSON.stringify([g,b.mode,b.order,b.pkg,b.hash])
 const barrier=sn=>q('select * from barrier where sn=?').get(sn)
 function authorize(b,step){
   const gate=barrier(b.sn)
   if(gate&&gate.state!=='RELEASED')throw Error('frozen')
   if(gate&&step<=2)throw Error('past boundary')
   if(b.mode!=='lease')return {}
   const row=q('select * from lease where scope=?').get(scope(b))
   const c=clock()
   if(c.reconnecting)throw Error('sync required')
   if(!row||c.tick>=row.expires)throw Error('expired')
   if(c.offline){
     if(row.used>=row.quota)throw Error('quota')
     q('update lease set used=used+1 where scope=?').run(scope(b))
   }
   return {leaseEpoch:row.epoch,tick:c.tick,offline:c.offline}
 }
 function handle(method,x,packages){
   if(method==='POST /simulate'){
     if(!Number.isSafeInteger(x.tick)||x.tick<clock().tick)throw Error('clock rollback')
     q('update simulation set tick=?,offline=?,reconnecting=max(reconnecting,offline and ?=0)').run(x.tick,Number(!!x.offline),Number(!!x.offline))
     return []
   }
   if(method==='POST /reconcile'){
     for(const r of x.revocations)q('insert or ignore into revoked values(?,?)').run(r.mode,r.id)
     q('update simulation set reconnecting=0').run()
     return []
   }
   if(method==='POST /grant'){
     const {b,epoch,expires,quota}=x
     const key=scope(b),body=JSON.stringify([key,epoch,expires,quota])
     const prior=q('select * from lease where scope=?').get(key)
     if(prior?.body===body)return []
     if(![epoch,expires,quota].every(Number.isSafeInteger)||epoch<1||expires<=clock().tick||
        quota<0||epoch<=(prior?.epoch??0))throw Error('invalid lease')
     if(q('select 1 from revoked where mode=? and pkg=?').get(b.mode,b.pkg))throw Error('revoked')
     q('insert or replace into lease values(?,?,?,?,0,?)').run(key,epoch,expires,quota,body)
     return []
   }
   const {sn}=x,gate=barrier(sn)
   if(method==='POST /freeze'){
     const row=q('select body from binding where sn=?').get(sn)
     if(!row||JSON.parse(row.body).mode!=='migration'||gate&&gate.state!=='FROZEN')throw Error('invalid freeze')
     q("insert or ignore into barrier values(?,'FROZEN',?,null)").run(sn,row.body)
     return q('select body from outbox where id between ? and ?').all(JSON.parse(row.body).num*10,JSON.parse(row.body).num*10+9)
       .map(r=>JSON.parse(r.body).payload.step)
   }
   if(!gate)throw Error('no barrier')
   const target=JSON.stringify(x.target)
   if(method==='POST /install'){
     if(gate.target===target)return []
     const was=JSON.parse(gate.original)
     const p=packages.get(x.target.pkg)
     if(!p||!x.approval||gate.state!=='FROZEN'||target!==JSON.stringify({...was,pkg:p.p.id,hash:p.hash})||
        q('select 1 from revoked where mode=? and pkg=?').get(was.mode,p.p.id))throw Error('invalid migration')
     q('update binding set body=? where sn=?').run(target,sn)
     q("update barrier set state='INSTALLED',target=? where sn=?").run(target,sn)
   }else{
     if(gate.target!==target)throw Error('not installed')
     q("update barrier set state='RELEASED' where sn=?").run(sn)
   }
   return []
 }
 return {authorize,handle,offline:()=>clock().offline}
}
