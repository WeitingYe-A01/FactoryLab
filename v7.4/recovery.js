'use strict'
const {db,fs,tx}=require('./net'),{engine,envelope}=require('./inbox')
const {fork}=require('node:child_process'),{once}=require('node:events')
const assert=require('node:assert/strict')
const id=process.argv[2]||crypto.randomUUID(),stage=process.argv[3]
assert.match(id,/^[a-f0-9-]{36}$/)
const first=envelope(1,'rotor',1,[],{event:{id:1}})
const second=envelope(2,'motor',1,[1],{event:{id:2}})
function open(name){
 const d=db(id+'/'+name)
 d.exec('create table if not exists product(id integer primary key)')
 const box=engine(d,'C',p=>d.prepare('insert into product values(?)').run(p.event.id),require('./variant')('I'))
 return {d,box,count:table=>d.prepare('select count(*) n from '+table).get().n}
}
if(stage){
 const {d,box}=open(stage)
 const cut=()=>{process.send('point');Atomics.wait(new Int32Array(new SharedArrayBuffer(4)),0,0,30000)}
 d.exec('pragma wal_autocheckpoint=0')
 box.accept([second,first],stage==='receipt'?cut:undefined)
 if(stage==='ack')cut()
 box.drain(1,stage==='projection'?cut:undefined)
 if(stage==='committed')cut()
 if(stage==='checkpoint'){
 // Reader holds a pre-update snapshot, deliberately keeping FULL blocked.
 const reader=db(id+'/'+stage)
 reader.exec('begin;select * from product')
 box.drain()
 d.exec('pragma busy_timeout=20000')
 process.send('point')
 const r=d.prepare('pragma wal_checkpoint(FULL)').get()
 process.send({finished:r})
 reader.close()
 }
}else main()
async function main(){
 fs.mkdirSync('data/'+id)
 const results={}
 for(const tag of ['receipt','ack','projection','committed','checkpoint']){
 const child=fork(__filename,[id,tag])
 const exit=once(child,'exit')
 let returned=false
 child.on('message',m=>{if(m.finished)returned=true})
 assert.equal((await once(child,'message'))[0],'point')
 if(tag==='checkpoint')await new Promise(resolve=>setTimeout(resolve,300))
 child.kill('SIGKILL');await exit
 assert(!returned)
 const {d,box,count}=open(tag)
 const expected=tag==='checkpoint'?2:tag==='committed'?1:0
 assert.equal(count('event_store'),tag==='receipt'?0:2)
 assert.equal(count('inbox'),count('event_store'))
 assert.equal(count('product'),expected)
 assert.equal(count('history'),expected)
 const status=box.accept([first,second])
 assert(status.every(s=>s===(tag==='receipt'?'RECEIVED':'DUPLICATE')))
 box.drain();box.drain()
 for(const t of ['product','history','event_store','applied'])assert.equal(count(t),2)
 assert.equal(count('dep where ok=0'),0)
 assert.throws(()=>d.exec('update event_store set body=null'),/immutable/)
 assert.throws(()=>d.exec('delete from event_store'),/immutable/)
 assert.equal(d.prepare('pragma integrity_check').get().integrity_check,'ok')
 results[tag]={before:expected,after:2,redelivery:status}
 d.close()
 }
 fs.writeFileSync('results/recovery.json',JSON.stringify(results,null,2))
 console.log(results)
}
