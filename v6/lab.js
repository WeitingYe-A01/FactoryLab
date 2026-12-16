const {serve,post,fs}=require('./network'),{fork}=require('node:child_process'),{DatabaseSync}=require('node:sqlite')
let child,s={},saved=[]
function read(file,query){
 if(!fs.existsSync(file))return []
 const d=new DatabaseSync(file,{readOnly:true})
 try{d.exec('pragma busy_timeout=800');return d.prepare(query).all()}catch{return []}finally{d.close()}
}
function history(){
 const files=fs.readdirSync('data').filter(x=>/^[a-f0-9-]{36}$/.test(x)).map(x=>'data/'+x+'/summary.json').filter(f=>fs.existsSync(f))
 saved=files.sort((a,b)=>fs.statSync(b).mtimeMs-fs.statSync(a).mtimeMs).slice(0,10).map(f=>JSON.parse(fs.readFileSync(f)))
}
history();s=saved[0]||{}
serve(0,async(path,b,reply,res)=>{
 if(path==='GET /'){res.writeHead(200,{'Content-Type':'text/html;charset=utf-8'});return res.end(fs.readFileSync('live.html'))}
 const dir='data/'+s.run+'/'
 if(path==='GET /stats'){
 const cases=s.mode==='manual'?read(dir+'center.db','select * from cases order by parent'):[]
 return reply(200,{...s,busy:!!child,cases:cases.map(({signature,...x})=>x),history:saved})
 }
 if(path==='POST /decision'){
 if(!child||s.mode!=='manual'||s.run!==b.run||!s.online)return reply(409,{})
 const a=await post(4,'/manual',b)
 return reply(a.status||503,{})
 }
 if(path==='POST /trace'){
 if(!Number.isSafeInteger(b.sn)||b.sn<1||b.sn>s.qty||!s.run)return reply(400,{})
 const rows=[1,2,3].flatMap(g=>read(dir+'gw'+g+'.db','select j.*,c.pass,c.first,c.source from jobs j left join checks c on c.task=j.id where j.sn='+b.sn))
 return reply(200,rows.sort((a,b)=>a.id-b.id))
 }
 if(path==='POST /stop'){if(child?.connected)child.send('stop');return reply(200,{})}
 if(path==='POST /shutdown'&&!child){reply(200,{});return setTimeout(()=>process.exit(),150)}
 if(path!=='POST /start')return reply(404,{})
 if(child||!['auto','manual','fast','stress'].includes(b.mode))return reply(409,{})
 const m=b.mode==='stress'?'fast':b.mode
 s={state:'starting',mode:m}
 child=fork('./flow.js',[m,b.mode==='stress'?100000:10000])
 child.on('message',x=>s=x)
 child.on('exit',code=>{child=null;if(code&&s.state!=='stopped')s.state='error';history()})
 reply(200,{})
})
