const {db,fs}=require('./net'),{engine,envelope}=require('./inbox')
const assert=require('node:assert/strict'),{fork}=require('node:child_process'),{once}=require('node:events')
const {Limiter,diskOK}=require('./sender')
const sleep=ms=>new Promise(r=>setTimeout(r,ms))
const ev=(i,deps=[],p={})=>envelope(i,'E'+i,1,deps,p)
const version=i=>envelope(i,'M',i,[],{clock:100-i},1,i,i>1?i-1:null)
const dir=process.argv[2]||crypto.randomUUID()
if(process.argv[3])crash(+process.argv[3])
else main()
function crash(stage){
 const e=engine(db(dir+'/kill'+stage))
 const hit=()=>{process.send('cut');Atomics.wait(new Int32Array(new SharedArrayBuffer(4)),0,0,60000)}
 e.accept([ev(1)],stage===13?hit:undefined)
 if(stage===14)hit()
 if(stage===17){e.claim(1,200);hit()}
 e.drain(1,stage===15?hit:undefined)
 hit()
}
async function main(){
 fs.mkdirSync('data/'+dir)
 const results={}
 const pass=(k,v)=>{results[k]=v;console.log(k,v)}
 const make=name=>{
 const d=db(dir+'/'+name),e=engine(d)
 return {...e,d,row:id=>e.q('select * from inbox where id=?').get(id),n:()=>e.q('select count(*) n from applied').get().n}
 }
 const a=make('strict')
 a.accept(Array(100).fill(version(1)));a.accept([version(5),version(3)])
 assert.equal(a.drain(),1);assert.equal(a.n(),1);assert.equal(a.metric.duplicates,99)
 pass('F01','99 duplicate deliveries, one application')
 assert.equal(a.accept([ev(1)])[0],'CONFLICT');pass('F02','different body rejected')
 assert.equal(a.row(3).status,'WAITING');pass('F03','only V1')
 const cp=a.watermark(1,1,5);assert.equal(cp.received,1)
 assert.equal(a.q('select seq from gap').get().seq,2)
 a.accept([version(2)]);assert.equal(a.drain(),2)
 assert.equal(a.watermark(1,1,5).received,3)
 a.accept([version(4)]);assert.equal(a.drain(),2)
 assert.equal(a.watermark(1,1,5).done,5)
 pass('F04/F05/F22','recovered V2/4, contiguous 5 despite decreasing clock')
 assert.equal(a.accept([envelope(6,'M',5,[],{},1,6,4)])[0],'CONFLICT')
 pass('F06','entity version collision')
 for(const [j,order] of [[7,[1,2,3,4]],[8,[4,3,2,1]],[9,[1,4,3,2]]]){
 const b=make('dep'+j)
 for(const i of order){
 const x=ev(i,i===4?[1,2,3]:[])
 b.accept([x,x]);b.drain()
 }
 b.drain()
 assert.equal(b.n(),4);assert.equal(b.row(4).leftN,0)
 assert.equal(b.row(4).status,'COMPLETED')
 pass('F0'+j,'dependency order '+order)
 }
 await require('./race')(dir);pass('F09-parallel','2 connections, 100 dependency pairs, no repair')
 const missing=make('permanent')
 missing.accept([version(1),version(3)]);missing.watermark(1,1,3)
 const ts=Date.now()
 for(let i=1;i<=5;i++)assert.deepEqual(missing.requestGap(1,1,ts+20000*i),[2])
 assert.deepEqual(missing.requestGap(1,1,ts+120000),[])
 assert.equal(missing.q('select kind from issue').get().kind,'REPLAY_LIMIT')
 pass('F05-permanent','unresolved gap flagged, not skipped')
 const b=make('deps')
 b.accept([ev(2,[1]),ev(1),ev(1)]);b.drain();b.accept([ev(1)]);b.drain()
 assert.equal(b.row(2).leftN,0);pass('F10','counter stable')
 b.accept([ev(3,[4]),ev(4,[3])]);assert.equal(b.repair(),2)
 assert.equal(b.row(3).status,'CONFLICT');pass('F11','cycle isolated')
 b.accept([ev(5)]);assert.equal(b.accept([ev(5)])[0],'DUPLICATE')
 pass('F12','redelivery after lost response')
 for(let k=13;k<=17;k++){
 const w=fork('tests.js',[dir,k])
 await once(w,'message')
 const exited=once(w,'exit');w.kill('SIGKILL');await exited
 const t=make('kill'+k)
 assert.equal(t.n(),+(k===16))
 if(k===13){assert(!t.row(1));t.accept([ev(1)])}
 if(k===17){assert.equal(t.row(1).status,'PROCESSING');await sleep(250)}
 t.drain();t.drain();assert.equal(t.n(),1)
 pass('F'+k,'process killed, exactly one applied')
 }
 b.d.exec("delete from inbox where id=1 and status='COMPLETED'")
 b.accept([ev(6,[1])]);assert.equal(b.row(6).status,'READY')
 assert.equal(b.accept([ev(1)])[0],'DUPLICATE')
 pass('F18','proof survives cleanup')
 const l=new Limiter(),delays=[]
 for(let i=0;i<12;i++){const t=l.fail();assert(t<=30000&&t>=Math.min(30000,100*2**i)/2);delays.push(Math.round(t))}
 assert.equal(l.state,'OPEN');assert.equal(l.budget(),0)
 l.until=0;assert.equal(l.budget(),1);assert.equal(l.state,'HALF-OPEN')
 l.ok(1,8000);assert.equal(l.rate,500);pass('F19/F20',delays)
 b.d.exec('insert into auth values(1,2)')
 assert.equal(b.accept([ev(7)])[0],'STALE');pass('F21','epoch rejected')
 const c=make('batch')
 c.accept([ev(7,[],{poison:true}),ev(8),ev(9,[],{retry:true})])
 c.drain();assert.equal(c.row(7).status,'DEAD');assert.equal(c.row(8).status,'COMPLETED')
 await sleep(120);c.drain();assert.equal(c.row(9).status,'COMPLETED');pass('F23','bad isolated, retry completed')
 assert(!diskOK(Number.MAX_SAFE_INTEGER));pass('F24','disk threshold blocked')
 const z=make('retention')
 z.accept([ev(1),ev(2,[9])]);z.drain()
 assert.equal(z.compact(0),0)
 assert.equal(z.compact(Date.now()+1),1)
 assert.equal(z.row(1).body,null);assert(z.row(2).body)
 assert.equal(z.accept([ev(1)])[0],'DUPLICATE')
 assert.equal(z.accept([ev(1,[],{diff:true})])[0],'CONFLICT')
 z.accept([ev(3,[1]),ev(9)]);z.drain();z.drain()
 assert.equal(z.n(),4);assert.equal(z.row(3).status,'COMPLETED')
 pass('F25','compaction protects pending, dedupe, conflict and late dependencies')
 const u=make('rollback')
 u.accept([ev(1),ev(2,[1])])
 assert.throws(()=>u.drain(256,()=>{throw Error('constraint')}))
 assert.equal(u.n(),0);assert.equal(u.row(2).leftN,1)
 u.drain();u.drain();assert.equal(u.n(),2)
 pass('F26','batch rollback restores dependency counter and progress')
 const {batch,quota}=require('./policy')
 assert.deepEqual([0,1000,10000,100000,500000].map(x=>batch(x)[0]),[64,256,512,1024,2048])
 assert.equal(quota(0,10000,1e9),8000)
 assert.equal(quota(50000,10000,1e9),1600)
 assert.equal(quota(0,10000,1),500)
 pass('F27','batch and feedback thresholds')
 const old=process.env.PROFILE
 process.env.PROFILE='G'
 const credit=new Limiter()
 credit.tokens=20;credit.rate=4000;credit.last=Date.now()-40
 credit.ok(20,4000)
 assert(credit.tokens>=160&&credit.tokens<=256)
 if(!old)delete process.env.PROFILE;else process.env.PROFILE=old
 pass('F28','HTTP round-trip returns token credit')
 const v=make('sets')
 v.d.exec('create table history(id integer primary key,body);create table inventory(id integer primary key,code,lot)')
 const rows=[1,2,3].map(id=>({id,s:1,parts:[[id,'a','b']],links:[]}))
 const project=require('./project')
 v.accept(rows.map(x=>ev(x.id)))
 rows[1].parts[0][0]=1
 assert.throws(()=>v.drain(256,()=>project(v.q,100,rows)),/constraint/)
 assert.equal(v.n(),0);assert.equal(v.q('select count(*) n from history').get().n,0)
 rows[1].parts[0][0]=2
 v.drain(256,()=>project(v.q,100,rows))
 assert.equal(v.n(),3);assert.equal(v.q('select count(*) n from inventory').get().n,3)
 pass('F29','bulk inventory collision rolls back history and proofs before replay')
 fs.writeFileSync('results/tests.json',JSON.stringify(results,null,2)+'\n')
}
