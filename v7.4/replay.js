// Offline projection only. No server, device driver, Redis or outbound messages.
const {db,fs,tx}=require('./net'),{conn}=require('./model'),assert=require('node:assert/strict')
const {envelope}=require('./inbox'),project=require('./project')
function replay(run){
 assert.match(run,/^[a-f\d-]{36}$/)
 const s=JSON.parse(fs.readFileSync('data/'+run+'/summary.json'))
 assert(require('./variant')(s.variant).store&&s.state==='finished')
 const start=performance.now(),id=crypto.randomUUID(),d=db('replay-'+id),q=conn(d)
 d.exec("attach database 'file:data/"+run+"/hub.db?mode=ro' as src")
 const tables=['inventory','relation','replacement','terminal','progress',...(s.n===100000?['dispatch']:[])]
 // Use a fixed schema, never run DDL supplied by the source event stream.
 d.exec(`create table inventory(id integer primary key,code,lot);
 create table relation(child integer primary key,parent integer,pos,start,end,exec);
 create table replacement(child integer primary key,stamp);
 create table terminal(i integer primary key,stamp);
 create table progress(entity text primary key,v integer,last integer);
 create table dispatch(motor integer primary key,state);`)
 const seen=new Set(),versions=new Map()
 let batch=[],last=0
 // Synthetic ID = motor*10 + stage, a topological order for this route.
 for(;;){
 const list=q(`select a.id,a.entity,a.v,a.g,a.seq,a.epoch,a.hash,e.body
 from src.applied a join src.event_store e on e.id=a.id
 where a.id>? order by a.id limit 512`).all(last)
 if(!list.length)break
 tx(d,()=>{
 for(const x of list){
 const p=JSON.parse(x.body),prev=versions.get(x.entity)
 // Reconstruct MO001 route v7 using only raw payload and applied receipts.
 assert.equal(p.route,7);assert.equal(p.bom,12);assert.equal(p.workOrder,'MO001')
 const deps=p.event.s===4?[x.id-3,x.id-2,x.id-1]:[]
 const predecessor=p.event.s>=5?x.id-1:null
 assert.equal(p.event.id,x.id)
 assert.equal(envelope(x.id,x.entity,x.v,deps,p,x.g,x.seq,predecessor,x.epoch).hash,x.hash)

 assert(deps.every(i=>seen.has(i)))
 assert.equal(x.v,(prev?.v||0)+1)
 assert.equal(predecessor,prev?.id??null)
 seen.add(x.id);versions.set(x.entity,{v:x.v,id:x.id})
 q('insert into progress values(?,?,?) on conflict(entity) do update set v=excluded.v,last=excluded.last').run(x.entity,x.v,x.id)
 batch.push(p.event);last=x.id
 }
 project(q,s.n,batch,JSON.stringify,true)
 batch=[]
 })
 }
 assert.equal(seen.size,s.audit.applied)
 const counts={}
 for(const table of tables){
 const cols=q('pragma main.table_info('+table+')').all().map(x=>x.name)
 const src='src.'+table
 const count=t=>q('select count(*) n from '+t).get().n
 assert.equal(count(table),count(src))
 const diff=cols.map(c=>'x.'+c+' is not y.'+c).join(' or ')
 assert.equal(count(table+' x left join '+src+' y on x.'+cols[0]+'=y.'+cols[0]+' where '+diff),0)
 counts[table]=count(table)
 }
 assert.equal(q('pragma main.integrity_check').get().integrity_check,'ok')
 d.close()
 return {run,id,events:seen.size,counts,elapsedMs:Math.round(performance.now()-start)}
}
const data=process.argv.slice(2).map(replay)
console.log(data)
fs.writeFileSync('results/replay.json',JSON.stringify(data,null,2))
