// Same order, input, schema and WAL FULL. No HTTP, queue or adaptive scheduling.
const {fs,db,tx}=require('./net')
const {conn}=require('./model')
const project=require('./project')
const assert=require('node:assert/strict')
const run=crypto.randomUUID()
fs.mkdirSync('data/'+run)
const events=Array.from({length:51200},(_,i)=>({id:i+1,s:1,links:[],parts:[[i+1,'shaft','LOT'+Math.floor(i/200)]]}))
function test(mode,batch,trial){
 const d=db(run+'/'+mode+'-'+batch+'-'+trial)
 d.exec('create table history(id integer primary key,body);create table inventory(id integer primary key,code,lot);create index byLot on inventory(lot,id)')
 const prepare=conn(d)
 let inserts=0,commits=0
 const q=sql=>{inserts++;return prepare(sql)}
 const t=performance.now()
 for(let i=0;i<events.length;i+=batch){
 const list=events.slice(i,i+batch)
 tx(d,()=>{
 if(mode==='batch')project(q,events.length,list)
 else for(const x of list){
 q('insert into history values(?,?)').run(x.id,JSON.stringify(x))
 q('insert into inventory values(?,?,?)').run(...x.parts[0])
 }
 })
 commits++
 }
 const ms=Math.round(performance.now()-t)
 assert.equal(d.prepare("select count(*) n from history h join inventory i using(id) where json_extract(h.body,'$.parts[0][0]')=i.id and json_extract(h.body,'$.parts[0][1]')=i.code and json_extract(h.body,'$.parts[0][2]')=i.lot").get().n,events.length)
 assert.equal(d.prepare('pragma integrity_check').get().integrity_check,'ok')
 d.close()
 return {mode,batch,trial,events:events.length,inserts,commits,ms}
}
const cases=[['row',256],['batch',256],['batch',1280]],results=[]
for(let i=0;i<3;i++)for(let j=0;j<3;j++)results.push(test(...cases[(i+j)%3],i+1))
console.table(results)
fs.writeFileSync('results/groups-fixed.json',JSON.stringify(results,null,2)+'\n')
