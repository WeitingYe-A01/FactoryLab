const {Worker,isMainThread,workerData,parentPort}=require('node:worker_threads')
const {db,tx,fs}=require('./net'),{claim,allocate,cycle}=require('./guards'),{schema,packSQL,usable}=require('./model')
const assert=require('node:assert/strict')
if(!isMainThread){
 const {base,g,offset,barrier}=workerData,d=db(base+'/g'+g)
 const c=d.prepare(claim),a=d.prepare(allocate)
 const win=d.prepare('insert into applied values(?)')
 const gate=new Int32Array(barrier)
 parentPort.postMessage('ready')
 Atomics.wait(gate,0,0)
 let part=0,stock=0
 for(let i=0;i<25;i++)tx(d,()=>{
 if(c.run(103,g,2).changes){win.run(offset*25+i);part++}
 })
 if(g===4)for(let i=0;i<500;i++)stock+=a.run(8,8,'SC',8).changes
 parentPort.postMessage({g,part,stock})
}else main()
async function main(){
 const base=crypto.randomUUID()
 fs.mkdirSync('data/'+base)
 const init=g=>{
 const d=db(base+'/g'+g)
 d.exec(`create table part(id integer primary key,owner,version,qc,state,frozen,arrived);
 insert into part values(103,4,${g===4?2:1},'OK','free',0,1);
 create table applied(exec primary key);
 create table stock(lot primary key,free,reserved);
 insert into stock values('SC',10000,0);
 create table relation(child integer primary key,parent integer,end);
 ${cycle}
 insert into relation values(1,2,null),(2,3,null);`)
 return d
 }
 const d=init(4),e=init(5)
 schema(d)
 const rule=d.prepare(packSQL).all()[2],x={...d.prepare('select * from part').get(),code:'BR-6001-A'}
 usable(rule,x,4,2);usable(rule,{...x,code:'BR-6001-B'},4,2)
 for(const changes of [{code:'BR-6001-C'},{code:'BAD'},{qc:'NG'},{owner:5},{version:1},{arrived:0},{frozen:1},{state:'installed'}])assert.throws(()=>usable(rule,{...x,...changes},4,2))
 assert.throws(()=>d.exec('insert into relation values(3,1,null)'),/cycle/)
 const barrier=new SharedArrayBuffer(4),all=[]
 await Promise.all(Array.from({length:8},(_,offset)=>new Promise((resolve,reject)=>{
 const w=new Worker(__filename,{workerData:{base,g:offset<4?4:5,offset,barrier}})
 w.once('error',reject)
 w.once('message',()=>{all.push(new Promise((yes,no)=>{w.once('message',yes);w.once('error',no)}));resolve()})
 })))
 const gate=new Int32Array(barrier);Atomics.store(gate,0,1);Atomics.notify(gate,0)
 const rows=await Promise.all(all)
 const result={D:0,E:0,allocated:0}
 for(const row of rows){result[row.g===4?'D':'E']+=row.part;result.allocated+=row.stock}
 assert.deepEqual(result,{D:1,E:0,allocated:1250})
 assert.equal(d.prepare('select free from stock').get().free,0)
 assert.equal(d.prepare('select count(*) n from applied').get().n,1)
 assert.equal(e.prepare('select count(*) n from applied').get().n,0)
 console.log(result)
}
