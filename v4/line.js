const {db,tx}=require('./common'),{sql,pack,hash}=require('./rules')
const [run,line,qty]=process.argv.slice(2),id=+line,n=+qty
const d=db(run+'/line'+id),pkg=pack(d,2,id)
const checks=JSON.parse(pkg.body).rules.map(r=>hash(JSON.stringify(r)))
d.exec(`
CREATE TABLE pieces(sn INTEGER PRIMARY KEY,point INTEGER,lot INTEGER,status TEXT);
CREATE TABLE dimensions(sn INTEGER PRIMARY KEY,actual INTEGER,rev INTEGER,lastEvent TEXT);
CREATE TABLE lots(id INTEGER PRIMARY KEY,remaining INTEGER,good INTEGER,rework INTEGER);
CREATE TABLE changes(seq INTEGER PRIMARY KEY,eid TEXT UNIQUE,sn INTEGER,oldRev INTEGER,before INTEGER,delta INTEGER,after INTEGER,outcome TEXT,stamp INTEGER,digest TEXT, UNIQUE(sn,oldRev));
CREATE INDEX trace ON changes(sn,seq);
`)
tx(d,()=>{
 const lot=d.prepare('insert into lots values(?,?,0,0)'),piece=d.prepare("insert into pieces values(?,?,?,'ready')"),dim=d.prepare('insert into dimensions values(?,?,0,NULL)')
 for(let j=0;j<n;j++){
 const sn=id*1000000+j,point=j%48+1
 if(j%500===0)lot.run(j/500,Math.min(500,n-j))
 piece.run(sn,point,Math.floor(j/500))
 dim.run(sn,12345000+point*100+((j*7919+id*1237)%40001)-20000)
 }
})
const read=d.prepare(`SELECT rule.*,p.status,p.lot lotNo,m.actual,m.rev dimensionRev,l.remaining
 FROM (${sql}) rule JOIN pieces p ON p.sn=$sn AND p.point=rule.point
 JOIN dimensions m ON m.sn=p.sn JOIN lots l ON l.id=p.lot`)
const old=d.prepare('select * from changes where eid=?')
const update=d.prepare('update dimensions set actual=?,rev=rev+1,lastEvent=? where sn=? and rev=? and actual=?')
const mark=d.prepare("update pieces set status=? where sn=? and status='ready'")
const count=d.prepare('update lots set remaining=remaining-1,good=good+?,rework=rework+? where id=? and remaining>0')
const log=d.prepare('insert into changes(eid,sn,oldRev,before,delta,after,outcome,stamp,digest) values(?,?,?,?,?,?,?,?,?)')
let batches=0,peak=0,queries=0,written=0,conflicts=0,timer
const queue=[]
function replyFor({sn,eid,rev}){
 const prior=old.get(eid)
 if(prior)return prior.sn===sn&&prior.oldRev===rev?[200,{...prior,replay:true}]:[409,{}]
 const point=(sn%1000000)%48+1
 const rows=read.all({line:id,point,at:20261216,sn})
 queries++
 if(rows.length!==1)return [422,{}]
 const {actual,dimensionRev:version,status,lotNo,remaining,...r}=rows[0]
 if(hash(JSON.stringify(r))!==checks[point-1])return [422,{}]
 if(version!==rev||status!=='ready'||remaining<=0){conflicts++;return [409,{}]}
 const delta=Math.min(12000,Math.max(-12000,r.nominal-actual))
 const after=actual+delta,outcome=after>=r.lowerLimit&&after<=r.upperLimit?'OK':'NG'
 if(!update.run(after,eid,sn,rev,actual).changes)return [409,{}]
 if(!mark.run(outcome,sn).changes||!count.run(+(outcome==='OK'),+(outcome==='NG'),lotNo).changes)throw Error('invalid lot')
 log.run(eid,sn,rev,actual,delta,after,outcome,Date.now(),pkg.digest)
 return [200,{eid,sn,oldRev:rev,before:actual,delta,after,outcome}]
}
function flush(){
 clearTimeout(timer);timer=null
 const batch=queue.splice(0,96);if(queue.length)timer=setTimeout(flush,0)
 let results
 try{
 results=tx(d,()=>batch.map(replyFor))
 batches++;written+=results.filter(([code,x])=>code===200&&!x.replay).length
 }catch(e){console.error(e);results=batch.map(()=>[503,{}])}
 results.forEach(([code,data],j)=>batch[j].reply(code,data))
}
const server=require('./common').serve(id,(path,b,reply)=>{
 if(path!=='POST /adjust')return reply(404,{})
 if(!Number.isSafeInteger(b.sn)||b.sn<id*1000000||b.sn>=id*1000000+n||!Number.isSafeInteger(b.rev)||typeof b.eid!=='string'||!/^[0-9a-z-]{1,70}$/.test(b.eid))return reply(400,{})
 if(queue.length>=512)return reply(429,{})
 queue.push({...b,reply});peak=Math.max(peak,queue.length)
 if(queue.length>=96){if(!timer?.fast){clearTimeout(timer);timer=setTimeout(flush,0);timer.fast=true}}
 else if(!timer)timer=setTimeout(flush,20)
})
server.on('listening',()=>process.send({ready:id}))
setInterval(()=>process.send({id,batches,queries,written,peak,conflicts,queued:queue.length}),250)
process.on('disconnect',()=>process.exit())
process.on('message',()=>{if(queue.length)flush();d.close();process.exit()})

