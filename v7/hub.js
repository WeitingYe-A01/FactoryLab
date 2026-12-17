const {db,serve,tx}=require('./net'),{run,conn,receive}=require('./model')
const {n}=require('./model')
const d=db(run+'/hub'),q=conn(d)
d.exec(`create table if not exists history(id integer primary key,body);
create table if not exists relation(child integer primary key,parent integer,pos,start,end,exec);
create index if not exists descendants on relation(parent,end);
create table if not exists inventory(id integer primary key,code,lot);
create index if not exists byLot on inventory(lot,id);
create table if not exists replacement(child integer primary key,stamp);
create table if not exists terminal(i integer primary key,stamp);
create table if not exists stock(id integer primary key,lot,state);`)
require('./recall').seed(d,n)
function apply(x){
 const text=JSON.stringify(x)
 if(!q('insert or ignore into history values(?,?)').run(x.id,text).changes){
 if(q('select body from history where id=?').get(x.id).body!==text)throw Error('conflicting event')
 return
 }
 if(x.s<=4)for(const p of x.parts)q('insert into inventory values(?,?,?)').run(...p)
 for(const [child,parent,pos,t,id] of x.links)
 q('insert into relation values(?,?,?,?,(select stamp from replacement where child=?),?)').run(child,parent,pos,t,child,id)
 if(x.s===6){
 q('insert into replacement values(?,?)').run(x.i*100+3,x.t)
 q('update relation set end=? where child=?').run(x.t,x.i*100+3)
 }
 if(x.s===7||x.s===5&&x.result==='OK'){
 q('insert into terminal values(?,?)').run(x.i,x.t)
 if(n===100000)q('insert into dispatch values(?,?)').run(x.i*100,(x.i-1)%1000<25?'shipped':(x.i-1)%1000<35?'warehouse':'wip')
 }
}
serve(6,(path,b,reply)=>{
 if(!receive(path,b,reply))return
 if(path!=='POST /sync')return reply(404,{})
 try{tx(d,()=>b.rows.forEach(apply));reply(200,{sig:b.sig})}catch(e){reply(409,{error:e.message})}
}).on('listening',()=>{process.send({ready:true});setInterval(()=>process.send({g:6,done:q('select count(*) n from terminal').get().n}),600)})
process.on('disconnect',()=>process.exit())
