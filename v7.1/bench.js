const {fs,db,serve,post}=require('./net'),{engine,envelope}=require('./inbox'),assert=require('node:assert/strict')
const {fork}=require('node:child_process'),{once}=require('node:events')
const wait=t=>new Promise(r=>setTimeout(r,t))
const N=Number(process.argv[2]||1000),rate=N===1000?50:N===100000?1000:4000
if(![1000,100000,1000000].includes(N))throw Error('size')
const id=process.argv[3]||crypto.randomUUID()
if(!/^[a-f0-9-]{36}$/.test(id))throw Error('batch')
const file=id+'/seed',key=process.argv[4]||crypto.randomUUID()
const order=N===1000?3:N===100000?5:8
function row(i){
 const base=i-i%10,p=i%10
 const deps=p<5?[]:[1,2,3,4,5,...(p>5?[p]:[]),...(p===9?[6]:[])].map(k=>k+base)
 return envelope(i+1,'P'+i,1,deps,{op:p,stamp:1700000000000+i},1+i%5,1+Math.floor(i/5))
}
function receiver(){
 const d=db(file),e=engine(d)
 let pending=[],size=0,timer
 function flush(){
 timer=null;const batch=pending;pending=[];size=0
 const a=e.accept(batch.flatMap(x=>x.rows))
 let offset=0
 for(const x of batch){x.reply(200,{statuses:a.slice(offset,offset+x.rows.length)});offset+=x.rows.length}
 }
 const listener=serve(10,(path,b,reply)=>{
 if(b.key!==key)return reply(403,{})
 if(path==='POST /close'){if(timer){clearTimeout(timer);flush()};d.close();reply(200,{});listener.close(()=>process.exit());return}
 if(path!=='POST /in'||!Array.isArray(b.rows)||b.rows.length>256)return reply(400,{})
 if(size+b.rows.length>256){clearTimeout(timer);flush()}
 size+=b.rows.length;pending.push({rows:b.rows,reply});timer??=setTimeout(flush,10)
 }).on('listening',()=>process.send('ready'))
 process.on('disconnect',()=>process.exit())
}
async function load(){
 fs.mkdirSync('data/'+id)
 const w=fork('bench.js',[N,id,key,'receive'])
 try{
 await once(w,'message')
 const start=performance.now(),lat=[],groups=N/10
 let sent=0,ack=0,unique=0,dup=0,flight=0,fail=0,missing=0
 async function submit(rows){
 const t=performance.now();flight++
 const r=await post(10,'/in',{rows,key})
 flight--;lat.push(performance.now()-t)
 if(r.status===200){ack++;for(const s of r.statuses){if(s==='RECEIVED')unique++;else if(s==='DUPLICATE')dup++;else fail++}}
 else fail++
 }
 const repeat=N===1000?20:10,loss=N===1000?100:N===100000?50:20
 while(sent<groups){
 const due=Math.min(groups,Math.floor((performance.now()-start)*rate/1000))
 while(sent<due&&flight<384){
 const k=sent++,rows=[]
 for(let j=0;j<10;j++){
 const i=10*k+(k%10<order?9-j:j)
 if(i%loss===0){missing++;continue}
 rows.push(row(i));if(i%repeat===1)rows.push(row(i))
 }
 submit(rows)
 }
 await wait(2)
 }
 const sentMs=performance.now()-start
 while(flight)await wait(5)
 const httpMs=performance.now()-start
 for(let i=0;i<N;i+=loss*200){
 const rows=[];for(let j=i;j<Math.min(i+loss*200,N);j+=loss)rows.push(row(j))
 await submit(rows)
 }
 const exited=once(w,'exit')
 await post(10,'/close',{key});await exited
 assert.equal(fail,0);assert.equal(unique,N)
 const first=lat.slice(0,groups).sort((a,b)=>a-b)
 return {size:N,id,groups,target:rate,rps:Math.round(groups*1000/sentMs),ackRate:Math.round(groups*1000/httpMs),httpMs:Math.round(httpMs),requestsWithReplay:ack,unique,dup,missing,fail,p95:first[Math.ceil(groups*.95)-1],p99:first[Math.ceil(groups*.99)-1]}
 }finally{if(w.exitCode===null)w.kill()}
}
function test(mode){
 const name=id+'/'+mode,path='data/'+name+'.db'
 fs.copyFileSync('data/'+file+'.db',path,fs.constants.COPYFILE_EXCL)
 const d=db(name);d.prepare('update business_config set mode=?').run(mode)
 const e=engine(d,mode),start=performance.now(),cpu=process.cpuUsage()
 let done=0,peak=0,wal=0
 while(done<N&&performance.now()-start<120000){
 const k=e.drain()
 if(!k)break
 done+=k
 if(done%2048===0||done===N){peak=Math.max(peak,process.memoryUsage.rss());wal=Math.max(wal,fs.statSync(path+'-wal',{throwIfNoEntry:false})?.size||0)}
 }
 const used=process.cpuUsage(cpu),ms=Math.round(performance.now()-start)
 const count=sql=>d.prepare(sql).get().n
 assert.equal(count('select count(*) n from applied'),done)
 assert.equal(count('select count(*) n from dep'),3*N)
 assert.equal(count('select count(*) n from progress'),done)
 assert.equal(count("select count(*) n from dep x join applied a on a.id=x.child left join applied b on b.id=x.parent where b.id is null or b.stamp>a.stamp"),0)
 assert.equal(count("select count(*) n from progress p join inbox i on i.entity=p.entity where i.body!=p.value or p.v!=1"),0)
 const r={mode,done,remaining:N-done,ms,eps:Math.round(done*1000/ms),cpuMs:Math.round((used.user+used.system)/1000),rssMiB:Math.round(peak/1048576),walMiB:wal/1048576,...e.metric}
 d.close();r.dbMiB=fs.statSync(path).size/1048576
 return r
}
async function run(){
 const report=await load()
 const save=()=>fs.writeFileSync('results/bench-'+N+'.json',JSON.stringify(report,null,2)+'\n')
 console.log(report);report.results=[];save()
 for(const mode of ['C','B','A']){
 const r=test(mode);console.log(r);report.results.push(r);save()
 }
}
if(process.argv[5]==='receive')receiver();else run()
