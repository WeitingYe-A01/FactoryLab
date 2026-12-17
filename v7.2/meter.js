'use strict'
const fs=require('node:fs')
const now=()=>performance.now()
function cpu(){
 const c=process.threadCpuUsage()
 return (c.user+c.system)/1000
}
function attach(d,run,stride){
 const started=now(),base=cpu(),records={},commits={},series=[]
 const original=d.prepare.bind(d),exec=d.exec.bind(d)
 const oldest=original("select received from inbox where status='READY' order by received,id limit 1")
 const explain=new Set()
 const meter={phase:'idle',maxAge:0}
 function metric(key){
 return records[key]??={calls:0,timed:0,ms:0,max:0,rows:0}
 }
 function record(row,t){
 const dt=now()-t
 row.ms+=dt;row.timed++;row.max=Math.max(row.max,dt)
 return dt
 }
 function wrap(label,fn,method){
 const rows={}
 return function(...args){
 const r=rows[meter.phase]??=metric(meter.phase+' '+label)
 const timed=++r.calls%stride===1||stride===1
 const start=timed?now():0
 const result=fn(...args)
 if(timed)record(r,start)
 if(method==='run')r.rows+=Number(result.changes)
 if(method==='all')r.rows+=result.length
 if(method==='get'&&result)r.rows++
 return result
 }
 }
 meter.parse=wrap('JSON.parse',JSON.parse)
 meter.stringify=wrap('JSON.stringify',JSON.stringify)
 d.prepare=sql=>{
 const stmt=original(sql)
 const label=sql.replace(/\s+/g,' ').replace(/ values\s*\(.*/i,' VALUES …')
 if(/^select|^update/i.test(sql))explain.add(sql)
 for(const method of ['run','get','all'])stmt[method]=wrap(label,stmt[method].bind(stmt),method)
 // Include the time spent stepping the cursor, including early termination on a gap.
 const iter=stmt.iterate.bind(stmt)
 stmt.iterate=function*(...args){
 const r=metric(meter.phase+' '+label),t=now();r.calls++
 try{for(const x of iter(...args)){r.rows++;yield x}}finally{record(r,t)}
 }
 return stmt
 }
 d.exec=sql=>{
 const r=metric(meter.phase+' '+sql.slice(0,65))
 const commit=sql==='COMMIT'
 if(++r.calls%stride!==1&&stride!==1&&!commit)return exec(sql)
 const t=now();exec(sql)
 const ms=record(r,t)
 if(commit)(commits[meter.phase]??=[]).push(ms)
 }
 meter.snapshot=(pending,queued)=>{
 const first=oldest.get()
 series.push({ms:Math.round(now()-started),pending,queued,readyAgeMs:first?Date.now()-first.received:0,
 writerCpuMs:cpu()-base,rss:process.memoryUsage.rss(),heap:process.memoryUsage().heapUsed,
 wal:fs.statSync('data/'+run+'/hub.db-wal',{throwIfNoEntry:false})?.size||0})
 }
 meter.finish=()=>{
 const cpuMs=cpu()-base,elapsed=now()-started
 const t=now(),checkpoint=original('pragma wal_checkpoint(PASSIVE)').get(),checkpointMs=now()-t
 const plans=[]
 for(const sql of explain){
 const args=Array((sql.match(/\?/g)||[]).length).fill(1)
 plans.push({sql,plan:original('EXPLAIN QUERY PLAN '+sql).all(...args).map(x=>x.detail)})
 }
 const summary={}
 for(const [key,v] of Object.entries(commits)){
 v.sort((a,b)=>a-b)
 summary[key]=[50,95,99].map(p=>v[Math.ceil(v.length*p/100)-1])
 }
 for(const row of Object.values(records)){
 row.estimatedMs=row.ms*row.calls/row.timed
 row.meanUs=1000*row.ms/row.timed
 }
 return {stride,cpuMs,elapsed,records,series,plans,commitMs:summary,checkpoint,checkpointMs,maxAge:meter.maxAge}
 }
 return meter
}
module.exports={attach,cpu}
