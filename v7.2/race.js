const {Worker,isMainThread,workerData}=require('node:worker_threads')
const {db}=require('./net'),{engine,envelope}=require('./inbox')
const assert=require('node:assert/strict')
if(!isMainThread){
 const {file,child,barrier}=workerData
 const d=db(file),e=engine(d)
 Atomics.add(barrier,0,1)
 Atomics.notify(barrier,0)
 while(Atomics.load(barrier,0)<2)Atomics.wait(barrier,0,1,5000)
 for(let i=1;i<=100;i++){
 const id=i+(child?100:0)
 e.accept([envelope(id,'item'+id,1,child?[i]:[])])
 if(!child)e.drain(2)
 }
 d.close()
}
module.exports=async function race(dir){
 const file=dir+'/race',d=db(file),e=engine(d)
 const barrier=new Int32Array(new SharedArrayBuffer(4))
 await Promise.all([true,false].map(child=>new Promise((resolve,reject)=>{
 const w=new Worker(__filename,{workerData:{file,child,barrier}})
 w.on('error',reject)
 w.on('exit',code=>code?reject(Error('worker '+code)):resolve())
 })))
 while(e.drain()){}
 assert.equal(d.prepare('select count(*) n from applied').get().n,200)
 assert.equal(d.prepare('select count(*) n from dep where ok=1').get().n,100)
 d.close()
}
