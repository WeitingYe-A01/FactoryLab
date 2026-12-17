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
const {engine}=require('./inbox'),{map,diskOK}=require('./sender')
const {key,mac,checksum}=require('./model')
const box=engine(d,'C',p=>{
 if(p.package!==checksum||p.bom!==12||p.route!==7)throw Error('invalid payload')
 apply(p.event)
})
const stages={}
function time(name,fn){
 const t=performance.now(),r=fn(),v=stages[name]??={ms:0,count:0,max:0}
 const ms=performance.now()-t;v.ms+=ms;v.max=Math.max(ms,v.max);v.count++;return r
}
let paused=false,drop=false,queue=[],size=0,timer
const total=name=>q('select n from counters where name=?').get(name).n
function flush(){
 timer=null
 let batch=[],length=0
 while(queue.length&&queue[0].p.rows.length+length<=256){
 const item=queue.shift();batch.push(item);length+=item.p.rows.length
 }
 size-=length
 const status=time('accept',()=>box.accept(batch.flatMap(x=>x.p.rows)))
 let offset=0
 for(const {p,b,reply,res} of batch){
 const {g,epoch,high,rows}=p
 const result=status.slice(offset,offset+rows.length);offset+=rows.length
 const progress=time('checkpoint',()=>box.watermark(g,epoch,high))
 const gaps=progress.received<high?box.requestGap(g,epoch):[]
 const limit=total('received')-total('applied')>80000?2000:8000
 const ack={...progress,limit,gaps,rejected:result.some(x=>!['RECEIVED','DUPLICATE'].includes(x))}
 if(drop&&rows.length){drop=false;res.destroy();continue}
 reply(200,{ack,sig:mac(key,b.sig,ack)})
 }
 if(queue.length)timer=setImmediate(flush)
}
function tick(){
 if(!paused){
 const done=time('apply',()=>box.drain())
 if(done>=256)return setImmediate(tick)
 }
 setTimeout(tick,50)
}
serve(6,(path,b,reply,res)=>{
 const p=b.packet
 if(path!=='POST /sync'||b.run!==run||!p||b.sig!==mac(key,'/sync',p))return reply(403,{})
 if(!Array.isArray(p.rows)||p.rows.length>256||p.epoch!==1||![1,2,3,4,5].includes(p.g)||
 !Number.isSafeInteger(p.high)||p.high<0||p.rows.some(x=>x.g!==p.g||x.seq>p.high||x.hash!==map(x.payload.event,x.seq).hash))return reply(400,{})
 if(size+p.rows.length>8192||queue.length>=8192||!diskOK())return reply(429,{})
 queue.push({p,b,reply,res});size+=p.rows.length
 if(!timer)timer=setTimeout(flush,size>=256?0:10)
}).on('listening',()=>{
 process.send({ready:true});tick()
 // Keep the expensive repair sweep off the hot path.
 setInterval(()=>{if(!paused&&total('received')>total('applied')&&!q("select 1 from inbox where status='READY' limit 1").get())box.repair()},5000)
 setInterval(()=>{
 const applied=total('applied'),received=total('received')
 process.send({g:6,done:q('select count(*) n from terminal').get().n,received,applied,pending:received-applied,
 stages,queued:size,paused,duplicates:box.metric.duplicates,issues:q('select count(*) n from issue').get().n})
 },500)
})
process.on('message',a=>{if(a==='pauseHub')paused=true;if(a==='resumeHub')paused=false;if(a==='dropAck')drop=true})
process.on('disconnect',()=>process.exit())
