const {execFileSync}=require('node:child_process'),fs=require('node:fs')
process.chdir(__dirname)
const results=[]
for(let i=0;i<3;i++){
 const log=execFileSync(process.execPath,['test.js'],{encoding:'utf8'})
 const run=log.match(/[0-9a-f-]{36}/)[0]
 const r=JSON.parse(fs.readFileSync('data/'+run+'/report.json'))
 console.log(run,r.audit.events,r.audit.missing,r.audit.duplicateActions)
 results.push(r)
}
fs.writeFileSync('verified.json',JSON.stringify(results,null,2))
