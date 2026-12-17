const {db,fs,tx}=require('./net'),{run,conn,receive}=require('./model')
const {n}=require('./model')
const cfg=require('./variant')(process.env.VARIANT)
const d=db(run+'/hub'),q=conn(d)
if(!cfg.store)d.exec('create table if not exists history(id integer primary key,body)')
d.exec(`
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
 if(!cfg.store&&!q('insert or ignore into history values(?,?)').run(x.id,text).changes){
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
const {parentPort:port}=require('node:worker_threads')
const profile=process.env.PROFILE
const adaptive=profile>='C',bulk=profile>='D'&&process.env.GROUP_ARM!=='row',flow=profile>='E',archive=!cfg.omit
const policy=require('./policy'),project=require('./project')
let finishing=false,buffer=null,paused=false,drop=false,size=0,timer,queue=[],quota=8000,eps=20000
let compacted=0,fallbacks=0,cap=256,peakBatch=0
const box=engine(d,'C',p=>{
 if(p.package!==checksum||p.bom!==12||p.route!==7)throw Error('invalid payload')
 if(buffer)buffer.push(p.event)
 else apply(p.event)
},cfg)
if(archive)d.exec("create index if not exists retire on inbox(finished,id) where status='COMPLETED' and body is not null")
const meter=d.meter=+process.env.METER?require('./meter').attach(d,run,+process.env.METER):null
const times=[],observer=require('./checkpoint').observe(d,run+'/hub',cfg.checkpoint,times)
const experiment=process.env.GROUP_ARM?require('./group').attach(d,process.env.GROUP_ARM):null
const clean=()=>box.compact(Date.now()-2000,1024)
const stages={}
function time(name,fn){
 const prev=meter?.phase
 if(meter)meter.phase=name
 const t=performance.now(),r=fn(),v=stages[name]??={ms:0,count:0,max:0}
 const ms=performance.now()-t;v.ms+=ms;v.max=Math.max(ms,v.max);v.count++;if(meter)meter.phase=prev;return r
}
const total=name=>q('select n from counters where name=?').get(name).n
const pending=()=>total('received')-total('applied')
function flush(){
 if(finishing)return
 timer=null
 const batch=[]
 let length=0
 const max=experiment?.grouped?1280:adaptive?Math.max(256,policy.batch(size+pending())[0]):256
 while(queue.length&&queue[0].p.rows.length+length<=max){
 const item=queue.shift();batch.push(item);length+=item.p.rows.length
 }
 size-=length
 const replies=[]
 function persist(){
 const status=time('accept',()=>box.accept(batch.flatMap(x=>x.p.rows)))
 let offset=0
 for(const {id,p} of batch){
 const {g,epoch,high,rows}=p
 const result=status.slice(offset,offset+rows.length);offset+=rows.length
 const progress=time('checkpoint',()=>box.watermark(g,epoch,high))
 const gaps=progress.received<high?box.requestGap(g,epoch):[]
 const limit=flow?quota:pending()>80000?2000:8000
 const ack={...progress,limit,gaps,rejected:result.some(x=>!['RECEIVED','DUPLICATE'].includes(x))}
 if(drop&&rows.length){drop=false;replies.push({id,drop:true});continue}
 replies.push({id,ack})
 }
 }
 if(experiment){
 compacted+=experiment.receive(batch,persist,()=>{
 if(paused)return 0
 cap=1024
 const done=drain()
 peakBatch=Math.max(peakBatch,done)
 return done
 },clean)
 }else if(profile==='G')time('receiveTx',()=>tx(d,persist));else persist()
 for(const response of replies)port.postMessage(response)
 if(queue.length)timer=setImmediate(flush)
}
function drain(){
 if(!bulk)return box.drain(cap,undefined,null,adaptive?20:Infinity)
 buffer=[]
 try{
 const attempt=()=>box.drain(cap,()=>{if(buffer.length)time('project',()=>project(q,n,buffer,meter?.stringify,cfg.store))},null,experiment?.wide?35:20)
 return experiment?.joint?require('./group').protectedBatch(d,attempt):attempt()
 }catch(e){
 if(!e.message.includes('constraint'))throw e
 // The entire fast transaction was rolled back. Retry with per-event savepoints.
 fallbacks++;buffer=null;return box.drain(cap,undefined,null,20)
 }finally{buffer=null}
}
function tick(){
 if(!paused&&!(experiment?.joint&&queue.length)){
 cap=experiment?.wide?1024:adaptive?policy.batch(pending())[0]:256
 const done=experiment?experiment.stage('apply',drain):time('apply',drain)
 peakBatch=Math.max(peakBatch,done)
 if(done&&(adaptive||done>=256))return setImmediate(tick)
 }
 setTimeout(tick,adaptive?5:50)
}
port.on('message',async ({action,id,p})=>{
 if(action==='finishGroup'&&experiment){
 paused=true;finishing=true
 const start=performance.now()
 // Equalize cleanup debt after the measured production window.
 let tail=0,k
 if(archive)do{k=experiment.stage('tail',()=>box.compact(Date.now(),1024));tail+=k}while(k)
 const tailMs=performance.now()-start
 const wal=await observer.finish()
 times.sort((a,b)=>a-b)
 port.postMessage({measured:{...experiment.stats,wal,commitMs:[50,95,99].map(p=>times[Math.ceil(times.length*p/100)-1]),tailMs,tail,compacted,peakBatch,fallbacks}})
 return
 }
 if(action==='finishMeter'&&meter){port.postMessage({measured:meter.finish()});return}
 if(action){
 if(action==='pauseHub')paused=true
 if(action==='resumeHub')paused=false
 if(action==='dropAck')drop=true
 return
 }
 if(finishing)return
 queue.push({p,id});size+=p.rows.length
 const [target,delay]=experiment?.grouped?[1280,5]:adaptive?policy.batch(pending()+size):[256,10]
 if(!timer)timer=setTimeout(flush,size>=target?0:delay)
})
setInterval(()=>{if(!paused&&pending()&&!q("select 1 from inbox where status='READY' limit 1").get())box.repair()},5000)
if(archive)setInterval(()=>{
 if(!paused)compacted+=experiment?experiment.archive(clean):time('archive',clean)
},100)
let before=total('applied'),stamp=performance.now()
setInterval(()=>{
 const applied=total('applied'),received=total('received'),t=performance.now()
 const rate=(applied-before)*1000/(t-stamp)
 if(rate||received>applied)eps=.7*eps+.3*rate
 before=applied;stamp=t
 const stat=fs.statfsSync('data')
 // Waiting on upstream is not overload. Never starve the missing prerequisites.
 const busy=q("select 1 from inbox where status='READY' limit 1 offset 1023").get()
 quota=policy.quota(busy?received-applied:0,eps,stat.bavail*stat.bsize)
 if(!finishing)observer.sample(received-applied)
 meter?.snapshot(received-applied,size)
 port.postMessage({g:6,done:q('select count(*) n from terminal').get().n,received,applied,pending:received-applied,
 wal:observer.stats,queued:size,paused,stages,duplicates:box.metric.duplicates,issues:q('select count(*) n from issue').get().n,
 peakBatch,cap,compacted,fallbacks,eps:Math.round(rate),quota:flow?quota:null})
},500)
port.postMessage({ready:true});tick()
