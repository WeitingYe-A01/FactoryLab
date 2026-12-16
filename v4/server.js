const {serve,fs}=require('./common'),{fork}=require('node:child_process')
let child,s={}
if(fs.existsSync('last.json'))s=JSON.parse(fs.readFileSync('last.json'))
serve(0,(path,b,reply,res)=>{
 if(path==='GET /'){res.writeHead(200,{'Content-Type':'text/html;charset=utf-8'});return res.end(fs.readFileSync('index.html'))}
 if(path==='GET /stats')return reply(200,{...s,busy:!!child})
 if(path==='POST /stop'){if(child?.connected)child.send('stop');return reply(200,{})}
 if(path==='POST /shutdown'&&!child){reply(200,{});return setTimeout(()=>process.exit(),150)}
 if(path!=='POST /start')return reply(404,{})
 if(child)return reply(409,{})
 if(!['deferred','normal','fault'].includes(b.mode)||b.mode==='fault'&&b.seconds<6||!Number.isInteger(b.seconds)||b.seconds<1||b.seconds>60)return reply(400,{})
 s={state:'preparing'}
 child=fork('./run.js',[b.seconds,b.mode])
 child.on('message',x=>{s=x;if(x.audit)fs.writeFileSync('last.json',JSON.stringify(s,null,2))})
 child.on('exit',code=>{child=null;if(code||!s.audit)s.state='error'})
 reply(200,{})
})


