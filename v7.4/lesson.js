// Run after an E or J trial. No writes, network requests or device commands.
const { DatabaseSync } = require('node:sqlite')
const fs = require('node:fs')
const path = require('node:path')
const root = path.join(__dirname, 'data')
const uuid = /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/
const requested = process.argv[2]
if (requested && !uuid.test(requested)) throw Error('需要本机批次 UUID')
const choices = (requested ? [requested] : fs.readdirSync(root)).filter(id => {
  if (!uuid.test(id)) return false
  const file = path.join(root,id,'summary.json')
  if (!fs.existsSync(file)) return false
  const s = JSON.parse(fs.readFileSync(file,'utf8'))
  return s.state === 'finished' && ['E','J','I'].includes(s.variant)
})
const id = choices.sort((a,b) => fs.statSync(path.join(root,b,'summary.json')).mtimeMs -
                                 fs.statSync(path.join(root,a,'summary.json')).mtimeMs)[0]
if (!id) throw Error('请使用已完成的 E、I 或 J 批次')
const db = new DatabaseSync(path.join(root,id,'hub.db'),{readOnly:true})
try {
  console.log('批次',id)
  for (const [title,sql] of [
    ['五条事件的版本和流水', 'SELECT id,entity,v,prev,g,seq,status,leftN FROM inbox WHERE id BETWEEN 11 AND 15 ORDER BY id'],
    ['总装依赖', 'SELECT parent,child,ok FROM dep WHERE child=14 ORDER BY parent'],
    ['总装事件与完成凭据', `SELECT e.id,json_extract(e.body,'$.workOrder') AS work_order,
       json_extract(e.body,'$.route') AS route,json_extract(e.body,'$.event.result') AS result,
       a.id IS NOT NULL AS applied FROM event_store e LEFT JOIN applied a ON a.id=e.id WHERE e.id=14`],
    ['总装事件生成的装配关系', 'SELECT child,parent,pos,exec FROM relation WHERE exec=14 ORDER BY pos'],
    ['当前版本指向最后完成的事件', "SELECT entity,v,last FROM progress WHERE entity='motor-1'"],
    ['表与视图', "SELECT name,type FROM sqlite_schema WHERE name IN ('event_store','history','inbox','progress','applied') ORDER BY name"]
  ]) {
    console.log(title)
    console.table(db.prepare(sql).all())
  }
} finally { db.close() }
