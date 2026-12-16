const {db,tx,serve,fs}=require('./common'),{fork}=require('node:child_process')
const d=db('center')
d.exec('CREATE TABLE IF NOT EXISTS grants(token TEXT PRIMARY KEY,id INTEGER,lo INTEGER UNIQUE,hi INTEGER UNIQUE)')
d.exec('CREATE TABLE IF NOT EXISTS control(id INTEGER PRIMARY KEY,v INTEGER);INSERT OR IGNORE INTO control VALUES(1,1)')
let version=d.prepare('select v from control').get().v
const history=fs.readdirSync('data').filter(f=>f.endsWith('.json')).map(f=>{
 const head=Buffer.alloc(2048),fd=fs.openSync('data/'+f,'r')
 fs.readSync(fd,head);fs.closeSync(fd)
 try{return JSON.parse(head.toString().split(',"ledger":')[0]+'}').stats}catch{return null}
}).filter(x=>x&&x.run).sort((a,b)=>fs.statSync('data/'+b.run+'.json').mtimeMs-fs.statSync('data/'+a.run+'.json').mtimeMs).slice(0,6)
let lines={},workers={},load,stats={},closing=false
function launch(i){
 const w=workers[i]=fork('./line.js',[i,version])
 w.on('message',x=>lines[i]=x)
 w.on('exit',()=>{delete lines[i];delete workers[i];if(!closing)setTimeout(()=>launch(i),500)})
}
const server=serve(0,(path,b,reply,res)=>{
 if(path==='GET /'){res.writeHead(200,{'Content-Type':'text/html;charset=utf-8'});return res.end(fs.readFileSync('index.html'))}
 if(path==='POST /range'){
 if(![1,2,3].includes(b.id)||typeof b.token!=='string'||!/^[a-f0-9-]{36}$/.test(b.token))return reply(400,{})
 const a=tx(d,()=>{
 const old=d.prepare('SELECT * FROM grants WHERE token=?').get(b.token)
 if(old)return old
 const lo=d.prepare('SELECT COALESCE(MAX(hi),100000000)+1 lo FROM grants').get().lo
 d.prepare('INSERT INTO grants VALUES(?,?,?,?)').run(b.token,b.id,lo,lo+999)
 return {id:b.id,token:b.token,lo,hi:lo+999}
 })
 return reply(a.id===b.id?200:409,a)
 }
 if(path==='GET /stats')return reply(200,{version,history,lines,stats,busy:!!load,center:d.prepare('SELECT COUNT(*) blocks,MAX(hi) hi FROM grants').get()})
 if(path==='POST /version'){
 if(load||closing||![1,2].includes(b.v))return reply(409,{})
 d.prepare('update control set v=?').run(b.v)
 version=b.v
 for(const w of Object.values(workers))w.send({v:version})
 return reply(200,{version})
 }
 if(path==='POST /start'){
 if(!['A','B','C'].includes(b.mode)||Object.values(lines).some(x=>x.v!==version||Date.now()-x.at>2500))return reply(409,{})
 if(load||closing||Object.keys(lines).length!==3)return reply(409,{})
 if(!Number.isInteger(b.seconds)||b.seconds<1||b.seconds>60)return reply(400,{})
 stats={state:'warmup',mode:b.mode,v:version}
 load=fork('./load.js',[b.seconds,b.mode,version])
 load.on('message',x=>{stats=x;if(['finished','stopped'].includes(x.state)){history.unshift(x);history.length=Math.min(6,history.length)}});load.on('exit',()=>{load=null;if(['running','warmup'].includes(stats.state))stats.state='error'})
 return reply(200,{})
 }
 if(path==='POST /stop'){load?.send('stop');return reply(200,{})}
 if(path==='POST /shutdown'){reply(200,{});return shutdown()}
 reply(404,{})
})
server.on('listening',()=>{for(let i=1;i<=3;i++)launch(i);console.log('http://127.0.0.1:18600/')})
function shutdown(){
 if(closing)return
 closing=true;load?.send('stop')
 const check=setInterval(()=>{
 if(load)return
 clearInterval(check)
 server.close();for(const w of Object.values(workers))w.send('close')
 d.close();setTimeout(()=>process.exit(),1500)
 },100)
}
process.on('SIGINT',shutdown)






