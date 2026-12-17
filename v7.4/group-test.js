'use strict'
const {db,fs}=require('./net')
const {attach,protectedBatch}=require('./group')
const {engine,envelope}=require('./inbox')
const {fork}=require('node:child_process')
const {once}=require('node:events')
const assert=require('node:assert/strict')
const id=process.argv[2]||crypto.randomUUID()
assert.match(id,/^[a-f0-9-]{36}$/)
const event=i=>envelope(i,'P'+i,1,i===2?[1]:[])
const batch=[{p:{rows:[event(2)]}},{p:{rows:[event(3)]}}]
function setup(name){
 const d=db(id+'/'+name)
 d.exec('create table if not exists journal(id integer primary key)')
 const e=engine(d,'C',(_,x)=>d.prepare('insert into journal values(?)').run(x.id))
 return {d,e,g:attach(d,'all'),count:t=>d.prepare('select count(*) n from '+t).get().n}
}
function send(x,hook=()=>{}){
 return x.g.receive(batch,()=>{x.e.accept([event(2),event(3)]);hook()},
 ()=>protectedBatch(x.d,()=>x.e.drain()),()=>x.e.compact(Date.now()))
}
async function test(){
 fs.mkdirSync('data/'+id)
 const x=setup('rollback')
 x.e.accept([event(1)])
 assert.throws(()=>send(x,()=>{throw Error('abort before commit')}),/abort before commit/)
 assert.equal(x.count('journal'),0)
 assert.equal(x.count('inbox'),1)
 assert.equal(x.count('applied'),0)
 // Provoke a unique constraint in a nested bulk projection and retry.
 x.g.receive(batch,()=>x.e.accept([event(2),event(3)]),()=>{
 assert.throws(()=>protectedBatch(x.d,()=>x.e.drain(256,()=>x.d.exec('insert into journal values(1)'))),/constraint/)
 assert.equal(x.count('journal'),0)
 return x.e.drain()
 },()=>0)
 assert.equal(x.count('journal'),1)
 assert.equal(x.e.q('select status from inbox where id=2').get().status,'READY')
 x.e.drain()
 assert.equal(x.count('journal'),3)
 x.d.close()
 for(const stage of ['before','after']){
 const w=fork(__filename,[id,stage])
 const exit=once(w,'exit')
 const [message]=await once(w,'message')
 assert.equal(message,'cut')
 w.kill('SIGKILL');await exit
 const t=setup(stage),saved=stage==='after'
 assert.equal(t.count('inbox'),saved?3:1)
 assert.equal(t.count('journal'),saved?1:0)
 assert.equal(t.count('applied'),saved?1:0)
 send(t);t.e.drain()
 for(const name of ['inbox','journal','applied'])assert.equal(t.count(name),3)
 assert.equal(t.count('issue'),0)
 assert.equal(t.count('dep where ok=0'),0)
 assert.equal(t.d.prepare('pragma integrity_check').get().integrity_check,'ok')
 t.d.close()
 }
 console.log('PASS rollback, constraint fallback, kill before commit, kill after commit before response, idempotent replay')
}
if(!process.argv[3])test()
else{
 const x=setup(process.argv[3])
 x.e.accept([event(1)])
 const stop=()=>{process.send('cut');Atomics.wait(new Int32Array(new SharedArrayBuffer(4)),0,0,30000)}
 send(x,process.argv[3]==='before'?stop:undefined)
 stop()
}
