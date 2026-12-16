const {execFileSync}=require('node:child_process'),fs=require('node:fs')
process.chdir(__dirname)
const rounds=[]
for(let i=0;i<3;i++){
 const out=execFileSync(process.execPath,['test.js'],{encoding:'utf8',timeout:60000})
 const run=out.split(/\r?\n/)[0]
 const r=JSON.parse(fs.readFileSync('data/'+run+'/report.json'))
 console.log(run,r.report.executions,r.report.metrics.map(m=>[m.full,m.lostNotice,m.readback]))
 rounds.push(r)
}
fs.writeFileSync('verified.json',JSON.stringify(rounds,null,2))
fs.copyFileSync('data/'+rounds[0].run+'/traces.json','traces.json')
