const {db,fs}=require('./common'),assert=require('node:assert/strict')
const run=process.argv[2]
assert(/^[0-9a-f-]{36}$/.test(run))
const {ledger,sent,ack}=JSON.parse(fs.readFileSync('data/'+run+'/ledger.json'))
const center=db(run+'/central'),seen=new Set(),responses=new Map(ledger.map(x=>[x.sn,x]))
assert.equal(center.prepare('pragma integrity_check').get().integrity_check,'ok')
let ng=0,rows=0,missing=0,unconfirmed=0
const hist=center.prepare('select * from history where line=? and seq=?')
const lookup=center.prepare('select * from current where sn=?')
for(let i=1;i<=3;i++){
 const d=db(run+'/line'+i)
 assert.equal(d.prepare('pragma integrity_check').get().integrity_check,'ok')
 const high=d.prepare('select coalesce(max(seq),0) n from changes').get().n
 assert.equal(d.prepare('select seq from checkpoint').get().seq,high)
 assert.equal(center.prepare('select seq from progress where line=?').get(i).seq,high)
 const p=require('./rules').pack(d,2,i)
 for(const r of d.prepare('select c.*,m.actual,m.rev,m.lastEvent,p.status from changes c join dimensions m using(sn) join pieces p using(sn)').iterate()){
 const j=r.sn-i*1000000,target=12345000+(j%48+1)*100
 const before=target+((j*7919+i*1237)%40001)-20000
 const after=target+Math.sign(before-target)*Math.max(0,Math.abs(before-target)-12000)
 const result=Math.abs(after-target)<=(i===3?6500:5500)?'OK':'NG'
 assert(!seen.has(r.eid));seen.add(r.eid)
 assert.equal(r.digest,p.digest)
 assert.deepEqual([r.before,r.after,r.delta,r.actual,r.rev,r.lastEvent,r.status,r.outcome,r.oldRev],[before,after,after-before,after,1,r.eid,result,result,0])
 const h=hist.get(i,r.seq)
 for(const k of ['eid','sn','oldRev','before','delta','after','outcome','stamp','digest'])assert.equal(h[k],r[k])
 const c=lookup.get(r.sn)
 assert.deepEqual([c.actual,c.rev,c.eid,c.outcome],[after,1,r.eid,result])
 const a=responses.get(r.sn)
 if(!a)unconfirmed++
 else{assert.deepEqual([a.eid,a.before,a.after,a.delta,a.outcome],[r.eid,before,after,after-before,result]);responses.delete(r.sn)}
 rows++;if(result==='NG')ng++
 }
 assert.equal(d.prepare(`select count(*) n from (select lot from pieces join lots on lot=id group by lot having sum(status='ready')<>remaining or sum(status='OK')<>good or sum(status='NG')<>rework)`).get().n,0)
 assert.equal(d.prepare("select count(*) n from dimensions join pieces using(sn) where (status='ready')<>(rev=0)").get().n,0)
 d.close()
}
missing=responses.size
assert.equal(center.prepare('select count(*) n from history').get().n,rows)
assert.equal(center.prepare('select coalesce(sum(added),0) n from receipts').get().n,rows)
assert.equal(center.prepare('select count(*) n from current where rev=1').get().n,rows)
console.log(JSON.stringify({rows,ng,good:rows-ng,missing,unconfirmed,duplicates:0}))
assert.equal(rows,ack);assert.equal(missing+unconfirmed,0)


