const {db,tx,serve,post,fs}=require('./common')
const id=Number(process.argv[2]), d=db('line'+id)
d.exec(`CREATE TABLE IF NOT EXISTS ranges(lo INTEGER PRIMARY KEY,hi INTEGER,cur INTEGER,token TEXT UNIQUE);
CREATE TABLE IF NOT EXISTS events(eid TEXT PRIMARY KEY,sn INTEGER UNIQUE,part TEXT,mo TEXT,feature TEXT,reading TEXT,ts INTEGER,point INTEGER,v INTEGER,digest TEXT,mode TEXT,decision TEXT);
CREATE TABLE IF NOT EXISTS pending(token TEXT PRIMARY KEY)`)
const lookup=d.prepare('SELECT sn,reading,point,v,digest,decision FROM events WHERE eid=?'),insert=d.prepare("INSERT INTO events VALUES(?,?,?,?,?, ?,?,?,?,?,?,?)")
const active=d.prepare('SELECT * FROM ranges WHERE cur<=hi ORDER BY lo'),advance=d.prepare('UPDATE ranges SET cur=? WHERE lo=?')
const redis=require('./redis'),{sql,query,hash,open,pack,judge,key}=require('./rules')
const authority=open(),stmt=authority.prepare(sql)
d.exec('CREATE TABLE IF NOT EXISTS packages(v INTEGER PRIMARY KEY,digest TEXT,body TEXT);CREATE TABLE IF NOT EXISTS live(id INTEGER PRIMARY KEY,v INTEGER)')
let current,pendingReads=0
function activate(v){
 const p=pack(authority,v,id)
 const local=d.prepare('select * from packages where v=?').get(v)
 const body=local?local.body:p.body
 if(hash(body)!==p.digest||local&&local.digest!==p.digest)throw Error('edge checksum')
 const pkg=JSON.parse(body)
 if(pkg.i!==id||pkg.v!==v||pkg.rules.length!==48||pkg.rules.some((r,k)=>r.point!==k+1))throw Error('invalid package')
 const next={v,digest:p.digest,rules:pkg.rules,checks:pkg.rules.map(r=>hash(JSON.stringify(r))),key:key(v,id,p.digest)}
 tx(d,()=>{
 if(!local)d.prepare('insert into packages values(?,?,?)').run(v,p.digest,body)
 d.prepare('insert or replace into live values(1,?)').run(v)
 })
 current=next
}
activate(+process.argv[3])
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
 const rows=batch.map(({eid,reading,point,v,digest,mode,decision,label,product,workOrder})=>{
 const old=lookup.get(eid)
 if(old){if(old.reading!==reading||old.point!==point||old.v!==v||old.digest!==digest||old.decision!==decision)return [409,{}];dup++;return [200,{eid,sn:old.sn,replay:true,decision,v,digest}]}
 const r=ranges.find(x=>x.cur<=x.hi)
 if(!r)return [503,{}]
 const sn=r.cur++;insert.run(eid,sn,product,workOrder,label,reading,Date.now(),point,v,digest,mode,decision);n++;return [200,{eid,sn,decision,v,digest}]
 })
 for(const r of ranges)advance.run(r.cur,r.lo)
 return rows
 })
 ranges=ranges.filter(x=>x.cur<=x.hi);written+=n;duplicates+=dup;last=n;batches++
 results.forEach(([code,data],i)=>{if(code===503)reject++;batch[i].reply(code,data)})
 }catch(e){console.error(e);errors++;ranges=active.all();batch.forEach(x=>x.reply(503,{}))}
 refill();schedule()
}
serve(id,async(path,b,reply)=>{
 if(path!=='POST /event')return reply(404,{})
 if(typeof b.eid!=='string'||!new RegExp('^L'+id+'-[a-zA-Z0-9-]{1,80}$').test(b.eid)||typeof b.reading!=='string'||!/^\d{2}\.\d{6}$/.test(b.reading))return reply(400,{})
 const {point,v,mode,eid,reading}=b,p=current
 if(!['A','B','C'].includes(mode)||!Number.isInteger(point)||point<1||point>48||v!==p.v||b.digest!==p.digest)return reply(409,{})
 if(q.length+pendingReads>=cap){reject++;return reply(429,{})}
 pendingReads++
 try{
 let rule
 if(mode==='C')rule=p.rules[point-1]
 else{
 const raw=mode==='A'?JSON.stringify(query(stmt,v,id,point)):await redis('HGET',p.key,point)
 if(!raw||hash(raw)!==p.checks[point-1])throw Error('rule mismatch')
 rule=JSON.parse(raw)
 }
 if(p!==current)throw Error('version changed')
 const decision=judge(rule,reading)
 q.push({eid,reading,point,v,digest:p.digest,mode,decision,product:rule.product,workOrder:rule.workOrder,label:rule.label,reply:(code,x)=>reply(code,{...x,source:mode,hit:true}),time:Date.now()})
 peak=Math.max(peak,q.length);schedule()
 }catch{errors++;reply(503,{source:mode,hit:false})}
 finally{pendingReads--}
})
refill()
function report(){
 let wal=0;try{wal=fs.statSync('data/line'+id+'.db-wal').size}catch{}
 process.send({id,v:current.v,digest:current.digest,pendingReads,q:q.length,cap,peak,batches,last,written,reject,duplicates,errors,wal,ranges,total:d.prepare('SELECT COUNT(*) n FROM events').get().n,at:Date.now()})
}
setInterval(report,500)
process.on('disconnect',()=>process.exit())
process.on('message',msg=>{if(msg.v){try{activate(msg.v);report()}catch(e){console.error(e.message)}return}while(q.length)flush();d.close();process.exit()})







