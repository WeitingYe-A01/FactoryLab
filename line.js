const {db,tx,serve,post,fs}=require('./common')
const id=Number(process.argv[2]), d=db('line'+id)
d.exec(`CREATE TABLE IF NOT EXISTS ranges(lo INTEGER PRIMARY KEY,hi INTEGER,cur INTEGER,token TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS events(eid TEXT PRIMARY KEY,sn INTEGER UNIQUE,part TEXT,mo TEXT,feature TEXT,reading TEXT,ts INTEGER);
CREATE TABLE IF NOT EXISTS pending(token TEXT PRIMARY KEY)`)
const lookup=d.prepare('SELECT sn,reading FROM events WHERE eid=?'),insert=d.prepare("INSERT INTO events VALUES(?,?,'T11','MO001','FAI1 SPC A',?,?)")
const active=d.prepare('SELECT * FROM ranges WHERE cur<=hi ORDER BY lo'),advance=d.prepare('UPDATE ranges SET cur=? WHERE lo=?')
const q=[],cap=512,size=96,wait=20
let ranges=active.all(),busy=false,timer,batches=0,written=0,last=0,reject=0,duplicates=0,peak=0,errors=0
const remaining=()=>ranges.reduce((s,r)=>s+r.hi-r.cur+1,0)
async function refill(){
 if(busy||ranges.length>=2)return
 busy=true
 try{
 let token=d.prepare('SELECT token FROM pending').get()?.token
 if(!token){token=crypto.randomUUID();d.prepare('INSERT INTO pending VALUES(?)').run(token)}
 const a=await post(0,'/range',{id,token})
 if(a.status!==200||a.token!==token||a.id!==id||a.hi-a.lo!==999)throw Error('range unavailable')
 tx(d,()=>{d.prepare('INSERT INTO ranges VALUES(?,?,?,?)').run(a.lo,a.hi,a.lo,token);d.exec('DELETE FROM pending')})
 ranges=active.all()
 }catch(e){errors++;console.error(e.message);setTimeout(refill,500);return}
 finally{busy=false}
 if(ranges.length<2)refill()
 schedule()
}
function schedule(){
 if(!q.length)return
 if(q.length>=size&&remaining()>=size){if(timer?.fast)return;clearTimeout(timer);timer=setTimeout(()=>{timer=null;flush()},0);timer.fast=true}
 else if(!timer)timer=setTimeout(()=>{timer=null;flush()},Math.max(0,wait+q[0].time-Date.now()))
}
function flush(){
 const batch=q.splice(0,size)
 try{
 let n=0,dup=0
 const results=tx(d,()=>{
 const rows=batch.map(({eid,reading})=>{
 const old=lookup.get(eid)
 if(old){if(old.reading!==reading)return [409,{}];dup++;return [200,{eid,sn:old.sn,replay:true}]}
 const r=ranges.find(x=>x.cur<=x.hi)
 if(!r)return [503,{}]
 const sn=r.cur++;insert.run(eid,sn,reading,Date.now());n++;return [200,{eid,sn}]
 })
 for(const r of ranges)advance.run(r.cur,r.lo)
 return rows
 })
 ranges=ranges.filter(x=>x.cur<=x.hi);written+=n;duplicates+=dup;last=n;batches++
 results.forEach(([code,data],i)=>{if(code===503)reject++;batch[i].reply(code,data)})
 }catch(e){console.error(e);errors++;ranges=active.all();batch.forEach(x=>x.reply(503,{}))}
 refill();schedule()
}
serve(id,(path,b,reply)=>{
 if(path!=='POST /event')return reply(404,{})
 if(typeof b.eid!=='string'||!new RegExp('^L'+id+'-[a-zA-Z0-9-]{1,80}$').test(b.eid)||typeof b.reading!=='string'||!/^\d{2}\.\d{6}$/.test(b.reading))return reply(400,{})
 if(q.length>=cap){reject++;return reply(429,{})}
 q.push({eid:b.eid,reading:b.reading,reply,time:Date.now()});peak=Math.max(peak,q.length);schedule()
})
refill()
function report(){
 let wal=0;try{wal=fs.statSync('data/line'+id+'.db-wal').size}catch{}
 process.send({id,q:q.length,cap,peak,batches,last,written,reject,duplicates,errors,wal,ranges,total:d.prepare('SELECT COUNT(*) n FROM events').get().n,at:Date.now()})
}
setInterval(report,500)
process.on('disconnect',()=>process.exit())
process.on('message',()=>{while(q.length)flush();d.close();process.exit()})

