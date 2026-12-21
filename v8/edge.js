'use strict'
const {db,tx,serve}=require('./net')
const {digest,envelope}=require('./inbox')
const redis=require('./redis')
const [run,number,token]=process.argv.slice(2), g=Number(number)
const d=db(run+'/gw'+g)
d.exec(`create table if not exists package(id primary key,hash,body);
create table if not exists revoked(mode,pkg,primary key(mode,pkg));
create table if not exists binding(sn primary key,body);
create table if not exists outbox(id integer primary key,seq integer unique,body,acked default 0)`)
const q=s=>d.prepare(s)
const control=require('./control')(d,g)
const packages=new Map()
function load(row){
 const p=JSON.parse(row.body)
 if(p.id!==row.id||digest(p)!==row.hash)throw Error('checksum')
 packages.set(p.id,{p,hash:row.hash})
}
for(const r of q('select * from package').all())load(r)
function validate(b){
 const item=packages.get(b.pkg)
 if(!item||item.hash!==b.hash)throw Error('not prepared')
 if(q('select 1 from revoked where mode=? and pkg=?').get(b.mode,b.pkg))throw Error('revoked')
 const {p}=item
 const prior=q('select body from binding where sn=?').get(b.sn)
 if(prior&&prior.body!==JSON.stringify(b))throw Error('binding conflict')
 return {prior,p}
}
function execute(b,step){
 const {prior,p}=validate(b)
 if(!prior)throw Error('unbound')
 const base=b.num*10,id=base+step
 if(!p.route.includes(step)||Math.min(step,5)!==g)throw Error('wrong station')
 const old=q('select body from outbox where id=?').get(id)
 if(old)return JSON.parse(old.body)
 const proof=control.authorize(b,step)
 const deps=step===4?[base+1,base+2,base+3]:[]
 const v=step<=4?1:p.route.indexOf(step)-2
 const prev=v===1?null:base+p.route[p.route.indexOf(step)-1]
 const entity=step<4?b.sn+'-kit'+step:b.sn
 const data={...b,step,bom:p.bom,routeVersion:p.version,...proof}
 if(step===3)data.bearing=p.bearing
 if(step===4)Object.assign(data,{screws:p.screws,torque:p.torque})
 if(step===5)data.balance='OK'
 if(step===6){
   data.um=12500+[0,30,40,50,60][b.num%5]
   data.result=Math.abs(data.um-12500)<=p.tolerance?'OK':'NG'
 }
 const seq=q('select coalesce(max(seq),0)+1 n from outbox').get().n
 const event=envelope(id,entity,v,deps,data,g,seq,prev)
 q('insert into outbox(id,seq,body) values(?,?,?)').run(id,seq,JSON.stringify(event))
 return event
}
const server=serve(g,async(method,x,reply)=>{
 if(x.token!==token)return reply(403,{})
 try{
   let rows=[]
   if(control.offline()&&!['POST /execute','POST /simulate'].includes(method))throw Error('offline')
   switch(method){
    case 'POST /reconcile':case 'POST /simulate':case 'POST /grant':case 'POST /freeze':
    case 'POST /install':case 'POST /release':
     rows=tx(d,()=>control.handle(method,x,packages))
     break
    case 'POST /resend':rows=q('select body from outbox where acked=0 order by seq').all().map(r=>JSON.parse(r.body));break
    case 'POST /prepare':{
     const body=await redis('GET',run+':'+x.id)
     if(!body||digest(JSON.parse(body))!==x.hash||JSON.parse(body).id!==x.id)throw Error('checksum')
     tx(d,()=>{
       q('insert or ignore into package(id,hash,body) values(?,?,?)').run(x.id,x.hash,body)
       if(q('select hash from package where id=?').get(x.id).hash!==x.hash)throw Error('immutable')
     })
     load(q('select * from package where id=?').get(x.id))
     break
    }
    case 'POST /revoke':
     tx(d,()=>q('insert or ignore into revoked values(?,?)').run(x.mode,x.id))
     break
    case 'POST /bind':
     tx(d,()=>{for(const b of x.jobs){
       if(!validate(b).prior)q('insert into binding values(?,?)').run(b.sn,JSON.stringify(b))
     }})
     break
    case 'POST /execute': rows=tx(d,()=>x.jobs.map(b=>execute(b,x.step)));break
    case 'POST /ack':tx(d,()=>{for(const id of x.ids)q('update outbox set acked=1 where id=?').run(id)});break
    case 'POST /pending':rows=q('select id from outbox where acked=0').all();break
    default:return reply(404,{})
   }
   reply(200,{rows})
 }catch(e){reply(409,{error:e.message})}
})
server.on('listening',()=>process.send('ready'))
process.on('disconnect',()=>process.exit())
