'use strict'
const {tx}=require('./net')
const {createHash}=require('node:crypto')
const digest=x=>createHash('sha256').update(JSON.stringify(x)).digest('hex')
function envelope(id,entity,v,deps=[],payload={},g=1,seq=id,prev=null,epoch=1){
 const x={id,entity,v,prev,deps,g,seq,epoch,payload}
 return {...x,hash:digest(x)}
}
function valid(x){
 if(!x||!Array.isArray(x.deps)||x.deps.length>128||new Set(x.deps).size!==x.deps.length)return false
 const {id,entity,v,prev,deps,g,seq,epoch,payload,hash}=x
 return [id,v,g,seq,epoch,...deps].every(y=>Number.isSafeInteger(y)&&y>0)&&g<=5&&
 (typeof entity==='string'&&entity.length>0&&entity.length<=100)&&
 (v===1?prev===null:Number.isSafeInteger(prev)&&prev>0)&&payload&&typeof payload==='object'&&
 digest({id,entity,v,prev,deps,g,seq,epoch,payload})===hash
}
function engine(d,mode='C',project=()=>{},cfg=require('./variant')()){
 const {thinProgress,store,lean,omit}=cfg
 if(!['A','B','C'].includes(mode))throw Error('mode')
 const metric={queries:0,checked:0,commits:0,duplicates:0}
 const cache=new Map()
 const q=sql=>{metric.queries++;if(!cache.has(sql))cache.set(sql,d.prepare(sql));return cache.get(sql)}
 const write=fn=>{if(d.isTransaction)return fn();const r=tx(d,fn);metric.commits++;return r}
 d.exec(`pragma cache_size=-131072;pragma temp_store=memory;
 create table if not exists inbox(id integer primary key,entity text,v integer,prev integer,g integer,epoch integer,seq integer,hash text,${omit?'':'body text,'}received integer,status text,leftN integer,lease integer default 0,tries integer default 0,reason text,finished integer,unique(entity,v),unique(g,epoch,seq));
 create index if not exists ready on inbox(received,id) where status='READY';
 create index if not exists expired on inbox(lease) where status in ('PROCESSING','RETRY');
 create table if not exists dep(child integer,parent integer,ok integer,primary key(child,parent)) without rowid;
 create index if not exists reverseDep on dep(parent,child);
 create table if not exists progress(entity text primary key,v integer,last integer${thinProgress?'':',value text'});
 create table if not exists applied(id integer primary key,entity text,v integer,hash text,g integer,epoch integer,seq integer,stamp integer,unique(entity,v),unique(g,epoch,seq));
 create table if not exists issue(id integer,kind text,body text,stamp integer);
 create table if not exists checkpoint(g integer,epoch integer,high integer,received integer,done integer,primary key(g,epoch));
 create table if not exists gap(g integer,epoch integer,seq integer,tries integer,next integer,primary key(g,epoch,seq));
 create table if not exists auth(g integer primary key,epoch integer);
 create table if not exists counters(name text primary key,n integer);
 insert or ignore into counters values('received',0),('applied',0);
 create table if not exists business_config(mode text);
 `)
 if(store)d.exec(`create table if not exists event_store(id integer primary key,body text not null);
 create trigger if not exists immutable_update before update on event_store begin select raise(abort,'immutable'); end;
 create trigger if not exists immutable_delete before delete on event_store begin select raise(abort,'immutable'); end;
 create view if not exists history as select s.id,json_extract(s.body,'$.event') body from event_store s join applied a on s.id=a.id;`)
 const config=q('select mode from business_config').get()
 if(!config)q('insert into business_config values(?)').run(mode)
 else if(config.mode!==mode)throw Error('scheduler mismatch')
 function issue(id,kind,x){q('insert into issue values(?,?,?,?)').run(id||null,kind,JSON.stringify(x),Date.now());return kind}
 const count=id=>q('select count(*) n from dep where child=? and ok=0').get(id).n
 const waiting=`update inbox set status='READY' where id=? and status='WAITING' and leftN=0
 and v=coalesce((select v from progress where entity=inbox.entity),0)+1`
 function wake(id){q(waiting).run(id)}
 function recv(x,now){
 if(!valid(x))return issue(null,'INVALID',x)
 const {id,entity,v,prev,deps,g,seq,epoch,payload,hash}=x
 const known=q('select hash from inbox where id=? union all select hash from applied where id=? limit 1').get(id,id)
 if(known){
 if(hash!==known.hash)return issue(id,'CONFLICT',x)
 metric.duplicates++;return 'DUPLICATE'
 }
 if(epoch!==(q('select epoch from auth where g=?').get(g)?.epoch??1))return issue(id,'STALE',x)
 if(q('select 1 from applied where (entity=? and v=?) or (g=? and epoch=? and seq=?)').get(entity,v,g,epoch,seq))return issue(id,'CONFLICT',x)
 const body=(d.meter?.stringify||JSON.stringify)(payload)
 const added=omit?q("insert or ignore into inbox(id,entity,v,prev,g,epoch,seq,hash,received,status,leftN) values(?,?,?,?,?,?,?,?,?,'WAITING',0)").run(id,entity,v,prev,g,epoch,seq,hash,now):
 q("insert or ignore into inbox(id,entity,v,prev,g,epoch,seq,hash,body,received,status,leftN) values(?,?,?,?,?,?,?,?,?,?,'WAITING',0)").run(id,entity,v,prev,g,epoch,seq,hash,lean?null:body,now)
 if(!added.changes)return issue(id,'CONFLICT',x)
 if(store)q('insert into event_store values(?,?)').run(id,body)
 // Persist explicit dependency edges. Previous-version links are checked separately.
 for(const parent of deps)q('insert into dep values(?,?,exists(select 1 from applied where id=?))').run(id,parent,parent)
 if(deps.length)q('update inbox set leftN=? where id=?').run(count(id),id)
 wake(id)
 return 'RECEIVED'
 }
 function accept(rows,hook=()=>{}){
 return write(()=>{
 const now=Date.now(),result=rows.map(x=>recv(x,now))
 q("update counters set n=n+? where name='received'").run(result.filter(x=>x==='RECEIVED').length)
 hook()
 return result
 })
 }
 function promote(x){
 if(mode!=='A'){
 const updated=q('update dep set ok=1 where parent=? and ok=0 returning child').all(x.id)
 for(const {child} of updated){
 metric.checked++
 if(mode==='B')q('update inbox set leftN=? where id=?').run(count(child),child)
 else q('update inbox set leftN=leftN-1 where id=? and leftN>0').run(child)
 wake(child)
 }
 }
 const next=q('select id from inbox where entity=? and v=?').get(x.entity,x.v+1)
 if(next)wake(next.id)
 }
 function scan(){
 metric.checked+=q("select count(*) n from inbox where status='WAITING'").get().n
 d.exec(`update dep set ok=1 where ok=0 and exists(select 1 from applied a where a.id=dep.parent);
 update inbox set leftN=(select count(*) from dep where child=inbox.id and ok=0) where status='WAITING' and leftN>0 and not exists(select 1 from dep where child=inbox.id and ok=0);
 update inbox set status='READY' where status='WAITING' and leftN=0 and v=coalesce((select v from progress where entity=inbox.entity),0)+1;`)
 }
 const choose="select id from inbox where status='READY' order by received,id limit ?"
 function recover(now=Date.now()){
 q("update inbox set status='READY' where status in ('PROCESSING','RETRY') and lease<=?").run(now)
 }
 function claim(limit,ms=5000){
 return write(()=>{recover();return q("update inbox set status='PROCESSING',lease=? where id in ("+choose+") returning id").all(Date.now()+ms,limit)})
 }
 function apply(x){
 const last=q('select v,last from progress where entity=?').get(x.entity)
 if(x.v!==(last?.v??0)+1||x.prev!==(last?.last??null)||x.leftN!==0)throw Error('predecessor conflict')
 const payload=(d.meter?.parse||JSON.parse)(lean?q('select body from event_store where id=?').get(x.id).body:x.body)
 if(payload.poison)throw Error('invalid payload')
 if(payload.retry&&x.tries===0)throw Error('temporary')
 project(payload,x)
 const now=Date.now()
 if(d.meter)d.meter.maxAge=Math.max(d.meter.maxAge,now-x.received)
 if(thinProgress)q('insert into progress values(?,?,?) on conflict(entity) do update set v=excluded.v,last=excluded.last').run(x.entity,x.v,x.id)
 else q('insert into progress values(?,?,?,?) on conflict(entity) do update set v=excluded.v,last=excluded.last,value=excluded.value').run(x.entity,x.v,x.id,x.body)
 q('insert into applied values(?,?,?,?,?,?,?,?)').run(x.id,x.entity,x.v,x.hash,x.g,x.epoch,x.seq,now)
 q("update inbox set status='COMPLETED',finished=?,reason=null where id=?").run(now,x.id)
 promote(x)
 }
 function drain(limit=256,hook=()=>{},claimed=null,budget=Infinity){
 const deadline=performance.now()+budget
 return write(()=>{
 recover()
 if(mode==='A')scan()
 const items=claimed||q(choose).all(limit)
 let done=0
 for(const item of items){
 if(done && performance.now()>=deadline)break
 let x=q('select * from inbox where id=?').get(item.id),chain=0
 while(x&&(!done||performance.now()<deadline)&&done<limit&&chain++<64&&(x.status==='READY'||claimed&&x.status==='PROCESSING'&&x.lease>Date.now())){
 d.exec('savepoint single')
 try{apply(x);d.exec('release single');done++}
 catch(e){
 d.exec('rollback to single; release single')
 if(!['temporary','invalid payload','predecessor conflict'].includes(e.message)&&!e.message.includes('constraint'))throw e
 const state=e.message==='temporary'&&x.tries<3?'RETRY':e.message==='predecessor conflict'?'CONFLICT':'DEAD'
 q('update inbox set status=?,tries=tries+1,reason=?,lease=? where id=?').run(state,e.message,Date.now()+100,x.id)
 issue(x.id,state,e.message);break
 }
 x=q("select * from inbox where entity=? and v=? and status='READY'").get(x.entity,x.v+1)
 }
 }
 q("update counters set n=n+? where name='applied'").run(done)
 hook()
 return done
 })
 }
 function watermark(g,epoch,high){
 if(!Number.isSafeInteger(high)||high<0||epoch!==(q('select epoch from auth where g=?').get(g)?.epoch??1))throw Error('bad watermark')
 return write(()=>{
 q('insert into checkpoint values(?,?,?,0,0) on conflict(g,epoch) do update set high=max(high,excluded.high)').run(g,epoch,high)
 const a=q('select * from checkpoint where g=? and epoch=?').get(g,epoch)
 for(const field of ['received','done']){
 const table=field==='done'?'applied':'inbox'
 const seq=q('select seq from '+table+' where g=? and epoch=? and seq>? and seq<=? order by seq limit 8192').iterate(g,epoch,a[field],a.high)
 for(const r of seq){if(r.seq!==a[field]+1)break;a[field]++}
 }
 q('update checkpoint set received=?,done=? where g=? and epoch=?').run(a.received,a.done,g,epoch)
 q('delete from gap where g=? and epoch=? and seq<=?').run(g,epoch,a.received)
 if(a.received<a.high&&!q('select 1 from inbox where g=? and epoch=? and seq=?').get(g,epoch,a.received+1))
 q('insert or ignore into gap values(?,?,?,0,?)').run(g,epoch,a.received+1,Date.now()+300)
 return a
 })
 }
 function requestGap(g,epoch,now=Date.now()){
 return write(()=>{
 const gap=q('select seq,tries from gap where g=? and epoch=? and next<=? and tries<=5 order by seq limit 1').get(g,epoch,now)
 if(!gap)return []
 q('update gap set tries=tries+1,next=? where g=? and epoch=? and seq=?').run(now+1000*2**gap.tries,g,epoch,gap.seq)
 if(gap.tries===5){issue(null,'REPLAY_LIMIT',{g,epoch,seq:gap.seq});return []}
 return [gap.seq]
 })
 }
 function repair(){
 return write(()=>{
 recover();scan()
 const cycle=q(`with recursive links(child,parent) as (
 select child,parent from dep where ok=0 union select id,prev from inbox where status='WAITING' and prev is not null),
 path(a,b) as (select * from links union select path.a,links.parent from path join links on links.child=path.b)
 select distinct a from path where a=b`).all()
 for(const {a} of cycle){
 if(q("update inbox set status='CONFLICT',reason='cycle' where id=? and status='WAITING'").run(a).changes)issue(a,'CYCLE',{})
 }
 return cycle.length
 })
 }
 function compact(cutoff,limit=512){
 return write(()=>q("update inbox set body=null where id in (select id from inbox where status='COMPLETED' and body is not null and finished<=? and exists(select 1 from applied a where a.id=inbox.id and a.hash=inbox.hash) order by finished,id limit ?)").run(cutoff,limit).changes)
 }
 return {compact,q,accept,claim,drain,repair,watermark,requestGap,metric,choose}
}
module.exports={engine,envelope,digest}
