const fs=require('node:fs'),path=require('node:path'),assert=require('node:assert/strict')
const {DatabaseSync}=require('node:sqlite')
const root=fs.mkdtempSync(path.join(__dirname,'torn-'))
const source=path.join(root,'source.db')
const d=new DatabaseSync(source)
d.exec(`PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=0;
CREATE TABLE events(eid TEXT PRIMARY KEY,sn INTEGER UNIQUE,reading TEXT);
CREATE TABLE ranges(cur INTEGER); INSERT INTO ranges VALUES(100000001);
PRAGMA wal_checkpoint(TRUNCATE)`)
function batch(tag){
 d.exec('BEGIN IMMEDIATE')
 for(let i=0;i<96;i++)d.prepare("INSERT INTO events SELECT ?,cur,'12.345670' FROM ranges").run(tag+i),d.exec('UPDATE ranges SET cur=cur+1')
 d.exec('COMMIT')
 return fs.statSync(source+'-wal').size
}
const first=batch('A'),end=batch('B')
const results=[]
for(const bytes of [first,first+17,Math.floor((first+end)/2),end-1,end]){
 const file=path.join(root,bytes+'.db')
 fs.copyFileSync(source,file)
 fs.writeFileSync(file+'-wal',fs.readFileSync(source+'-wal').subarray(0,bytes))
 const recovered=new DatabaseSync(file)
 const n=bytes===end?192:96
 const row=recovered.prepare("select count(*) n,sum(eid like 'A%') a,max(sn) last,(select cur from ranges) cur from events").get()
 assert.equal(row.n,n);assert.equal(row.a,96);assert.equal(row.last,100000000+n);assert.equal(row.cur,row.last+1)
 assert.equal(recovered.prepare('pragma integrity_check').get().integrity_check,'ok')
 results.push({bytes,...row,integrity:'ok'})
 recovered.close()
}
d.close()
fs.writeFileSync(path.join(root,'report.json'),JSON.stringify({first,end,results},null,2))
console.log(root);console.table(results)
