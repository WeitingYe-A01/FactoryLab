const {db}=require('./net'),{start}=require('./cache'),{fork}=require('node:child_process')
const run=process.argv[2]
if(!/^[0-9a-f-]{36}$/.test(run))throw Error('run')
const n=db(run+'/hub').prepare('select count(*) n from terminal').get().n
start().then(w=>{
 const c=fork('audit.js',[],{env:{...process.env,RUN:run,N:n}})
 c.on('message',console.log)
 c.on('exit',code=>{w.kill();process.exit(code)})
})
