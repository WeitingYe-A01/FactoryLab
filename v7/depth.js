const {db,fs,tx}=require('./net'),{cycle}=require('./guards'),assert=require('node:assert/strict')
const base=crypto.randomUUID();fs.mkdirSync('data/'+base)
const d=db(base+'/active')
d.exec(`create table witness(seq integer);insert into witness values(0);
create table relation(child integer primary key,parent integer,start,end);
create index descendants on relation(parent,end);
${cycle}
vacuum into 'data/${base}/old.db'`)
const t=require('./trace')(d)
const start=performance.now()
tx(d,()=>{
 const add=d.prepare('insert into relation values(?,?,1,null)')
 for(let i=1;i<=10000;i++){
 for(let j=1;j<=4;j++)add.run(i*100+j,i*100+j-1)
 }
 d.exec('update witness set seq=1')
})
assert.throws(()=>d.exec('insert into relation values(100,104,1,null)'),/cycle/)
const check=require('./witness')
assert.throws(()=>check(db(base+'/old'),1),/stale/)
check(d,1)
for(let i=1;i<=10000;i++){
 const b=i*100
 assert.deepEqual(t.tree(i),[b+1,b+2,b+3,b+4])
 assert.deepEqual(t.reverse(b+4),[b,b+1,b+2,b+3])
}
console.log({levels:5,trees:10000,stale:'rejected',ms:Math.round(performance.now()-start)})
