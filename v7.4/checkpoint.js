'use strict'
const {Worker,parentPort,workerData}=require('node:worker_threads')
const {fs,db}=require('./net')
const now=()=>performance.now()
if(parentPort&&workerData?.checkpoint){
 const {name,adaptive,bounded}=workerData,d=db(name)
 d.exec('pragma wal_autocheckpoint=0')
 const state=d.prepare('pragma wal_checkpoint(NOOP)'),flush=d.prepare('pragma wal_checkpoint(PASSIVE)')
 const restart=bounded?d.prepare('pragma wal_checkpoint(RESTART)'):null
 if(bounded)d.exec('pragma busy_timeout=10')
 let pending=0,last=now()
 function tick(){
 const w=state.get(),lag=w.log-w.checkpointed
 const force=bounded&&w.log>=8192
 if(force||lag>0&&(!adaptive||lag>=(pending>1000?4096:768)||now()-last>1000)){
 const start=now(),r=(force?restart:flush).get()
 last=now()
 parentPort.postMessage({ms:last-start,force,frames:Math.max(0,r.checkpointed-w.checkpointed),busy:r.busy})
 }
 }
 const timer=setInterval(tick,adaptive?50:200)
 parentPort.on('message',x=>{
 if(x==='stop'){clearInterval(timer);d.close();parentPort.close()}
 else pending=x
 })
 parentPort.postMessage({ready:true})
}
function observe(d,name,mode,commitTimes){
 const file='data/'+name+'.db-wal',fd=fs.openSync(file,'r'),buf=Buffer.alloc(8)
 const size=d.prepare('pragma page_size').get().page_size
 const check=d.prepare('pragma wal_checkpoint(NOOP)')
 function salt(){fs.readSync(fd,buf,0,8,16);return buf.toString('hex')}
 let prev=check.get(),key=salt(),worker,stopping=false,enabled=true
 const stats={mode,frames:0,peakLog:0,advanced:0,passes:0,workerMs:0,workerFrames:0,fallback:0,peakFile:0}
 const auto=pages=>d.exec('pragma wal_autocheckpoint='+pages)
 function fallback(){
 if(stopping||!enabled)return
 enabled=false;stats.fallback++;auto(1000)
 }
 if(mode==='fixed'||mode==='adaptive'||mode==='bounded'){
 // Start with automatic checkpoints until the maintenance worker is ready.
 worker=new Worker(__filename,{workerData:{checkpoint:true,name,adaptive:mode!=='fixed',bounded:mode==='bounded'}})
 worker.on('error',fallback).on('exit',fallback).on('message',x=>{
 if(x.ready){if(enabled&&!stopping)auto(0);return}
 if(x.force){stats.restarts=(stats.restarts||0)+1;stats.busy=(stats.busy||0)+x.busy}
 stats.passes++;stats.workerMs+=x.ms;stats.workerFrames+=x.frames
 })
 }else auto(Number(mode))
 const exec=d.exec.bind(d)
 d.exec=sql=>{
 if(sql!=='COMMIT')return exec(sql)
 const t=now()
 exec(sql)
 commitTimes.push(now()-t)
 const w=check.get(),s=salt(),reset=s!==key
 stats.frames+=Math.max(0,w.log-(reset?0:prev.log))
 stats.advanced+=reset?Math.max(0,prev.log-prev.checkpointed)+w.checkpointed:Math.max(0,w.checkpointed-prev.checkpointed)
 stats.peakLog=Math.max(stats.peakLog,w.log)
 if((w.log>65536||w.log-w.checkpointed>16384)&&worker)fallback()
 if(w.log>262144||w.log-w.checkpointed>65536)throw Error('WAL backlog exceeded 256 MiB budget at 4K pages')
 prev=w;key=s
 }
 function sample(pending){
 if(worker&&!stopping)worker.postMessage(pending)
 stats.peakFile=Math.max(stats.peakFile,fs.fstatSync(fd).size)
 }
 async function finish(){
 sample(0);stopping=true
 if(worker&&worker.threadId!==-1)await new Promise(resolve=>{worker.once('exit',resolve);worker.postMessage('stop')})
 const t=now(),r=d.prepare('pragma wal_checkpoint(PASSIVE)').get()
 stats.finalMs=now()-t;stats.final=r
 stats.advanced+=Math.max(0,r.checkpointed-prev.checkpointed)
 stats.walBytes=stats.frames*(size+24)
 fs.closeSync(fd);d.exec=exec
 return stats
 }
 return {sample,finish,stats}
}
module.exports={observe}
