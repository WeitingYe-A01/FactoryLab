const {db,post,fs}=require('./common'),{fork}=require('node:child_process'),{once}=require('node:events'),assert=require('node:assert/strict')
;(async()=>{
 const run=crypto.randomUUID(),dir='data/'+run
 fs.mkdirSync(dir)
 const d=db('business');d.exec("vacuum into '"+dir+"/line1.db'");d.close()
 const w=fork('line.js',[run,1,100])
 try{
 const [ready]=await once(w,'message');assert.equal(ready.ready,1)
 for(let j=0;j<100;j+=10){
 const pairs=await Promise.all(Array.from({length:10},(_,k)=>{
 const submit=eid=>post(1,'/adjust',{sn:1000000+j+k,rev:0,eid:eid+(j+k)})
 return Promise.all([submit('a'),submit('b')])
 }))
 for(const p of pairs)assert.deepEqual(p.map(x=>x.status).sort(),[200,409])
 }
 const edge=db(run+'/line1')
 assert.equal(edge.prepare('select count(*) n from dimensions where rev=1').get().n,100)
 assert.equal(edge.prepare('select count(*) n from changes').get().n,100)
 console.log({run,committed:100,rejected:100})
 edge.close()
 }finally{w.kill()}
})()
