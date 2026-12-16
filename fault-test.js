const fs=require('node:fs'),path=require('node:path'),assert=require('node:assert/strict')
const {fork,execFileSync}=require('node:child_process'),{once}=require('node:events')
const sleep=ms=>new Promise(r=>setTimeout(r,ms))
const dir=fs.mkdtempSync(path.join(__dirname,'fault-'))
console.log(dir)
function copy(file,edits=[]){
 let src=fs.readFileSync(path.join(__dirname,file),'utf8')
 for(const [a,b] of edits){assert(src.includes(a),a);src=src.replace(a,b)}
 fs.writeFileSync(path.join(dir,file),src)
}
copy('common.js',[['18400+i','18500+i']])
copy('server.js',[['for(let i=1;i<=3;i++)launch(i);','process.send("ready");'],['127.0.0.1:18400','127.0.0.1:18500']])
copy('load.js');copy('verify.js')
copy('line.js',[
 ['function flush(){',`function fault(point,batch){
   const file='data/'+point+'.txt'
   if(fs.existsSync(file))return
   fs.writeFileSync(file,JSON.stringify(batch.map(x=>x.eid)))
   process.kill(process.pid,'SIGKILL')
 }
 function flush(){`],
 ['return rows','if(id===1&&written>=1800)fault("before",batch);return rows'],
 ['ranges=ranges.filter','if(id===2&&written>=3800)fault("after",batch);ranges=ranges.filter']
])
const {db,post}=require(path.join(dir,'common.js'))
let procs=[],load,summary={},exits=[]
function launch(i){
 const child=fork(i?'line.js':'server.js',i?[i]:[],{cwd:dir})
 procs[i]=child
 child.on('exit',()=>exits.push({i,pid:child.pid}))
 return child
}
async function boot(){
 await Promise.race([once(launch(0),'message'),sleep(3000).then(()=>{throw Error('center timeout')})])
 for(let i=1;i<=3;i++)launch(i)
 await sleep(600)
 assert(procs.every(p=>p.exitCode===null&&p.signalCode===null))
}
async function restart(i){
 const p=procs[i]
 await Promise.race([once(p,'exit'),sleep(5500).then(()=>{throw Error('fault timeout '+i)})])
 await sleep(400);launch(i)
}
async function cut(){
 const waits=procs.map(p=>once(p,'exit'))
 for(const p of procs)assert(p.kill('SIGKILL'))
 await Promise.all(waits)
}
async function test(){
 await boot()
 load=fork('load.js',[12],{cwd:dir})
 load.on('message',m=>summary=m)
 const finished=once(load,'exit')
 await Promise.all([restart(1),restart(2)])
 await sleep(2200)
 const atCut=summary.ack
 assert(atCut>0&&summary.state==='running')
 await cut()
 const walBytes=['center','line1','line2','line3'].map(f=>fs.statSync('data/'+f+'.db-wal').size)
 await sleep(450);await boot()
 await finished
 assert.equal(summary.state,'finished')
 const original=JSON.parse(fs.readFileSync('data/'+summary.run+'.json'))
 const ledger=original.ledger
 const saved=new Map()
 for(let i=1;i<=3;i++){
  const d=db('line'+i)
  assert.equal(d.prepare('pragma integrity_check').get().integrity_check,'ok')
  for(const e of d.prepare('select * from events').iterate())saved.set(e.eid,e)
  d.close()
 }
 let missingAck=0,committedNoAck=0
 const retry=[]
 for(const row of ledger){
  const [i,eid,reading,sn]=row,e=saved.get(eid)
  if(e)assert.equal(e.reading,reading)
  if(sn!==null){if(e?.sn!==sn)missingAck++}
  else{retry.push(row);if(e)committedNoAck++}
 }
 const before=JSON.parse(fs.readFileSync('data/before.txt')),after=JSON.parse(fs.readFileSync('data/after.txt'))
 assert(before.length&&after.length)
 assert(before.every(k=>!saved.has(k)))
 assert(after.every(k=>saved.has(k)))
 assert.equal(missingAck,0);assert.equal(saved.size,summary.ack+committedNoAck)
 const recovered={atCut,walBytes,exits:exits.slice(),before:before.length,after:after.length,missingAck,committedNoAck,notCommitted:retry.length-committedNoAck}
 console.log({summary,recovered})
 let dedup=0
 for(let k=0;k<retry.length;k+=180){
  await Promise.all(retry.slice(k,k+180).map(async row=>{
   const [i,eid,reading]=row
   const a=await post(i,'/event',{eid,reading})
   assert.equal(a.status,200);assert.equal(a.eid,eid)
   if(saved.has(eid)){assert(a.replay);assert.equal(a.sn,saved.get(eid).sn);dedup++}
   else assert(!a.replay)
   row[3]=a.sn
  }))
 }
 assert.equal(dedup,committedNoAck)
 fs.writeFileSync('data/reconciled.json',JSON.stringify({stats:{run:summary.run,sent:ledger.length,ack:summary.ack+retry.length},ledger}))
 const verify=execFileSync(process.execPath,['verify.js','reconciled.json'],{cwd:dir,encoding:'utf8'})
 console.log(verify)
 fs.writeFileSync('report.json',JSON.stringify({summary,recovered,retries:retry.length,dedup,verify},null,2))
}
test().catch(e=>{console.error(e);process.exitCode=1}).finally(()=>{
 for(const p of [...procs,load])if(p&&p.exitCode===null&&p.signalCode===null)p.kill('SIGKILL')
})
