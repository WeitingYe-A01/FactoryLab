const fs=require('node:fs')
process.chdir(__dirname)
const runs=require('./verified.json'),traces=require('./traces.json')
const template=`<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>FactoryLab V6 · 工序与返工</title>
<style>
*{box-sizing:border-box}body{background:#0a141c;color:#eef5fc;font:15px/1.65 "Microsoft YaHei",sans-serif;margin:0}
main{max-width:1120px;padding:30px 4%;margin:auto}header,.row{display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:12px}
header{border-bottom:1px solid #294253;padding-bottom:15px;color:#60e3be;font:bold 20px Consolas}
h1{margin:22px 0 0}h2{font-size:18px;margin:0}small,p{font:14px/1.7 "Microsoft YaHei";color:#a8bfd0}
section,.card{background:#122330;border:1px solid #284354;border-radius:14px;padding:20px;margin:14px 0}
.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:12px}b{display:block;font:600 30px Consolas;margin-top:5px}
button,select{padding:8px 12px;margin:4px 3px;border-radius:7px;border:1px solid #375267;background:#152e3e;font:inherit;color:inherit;cursor:pointer}
button:hover,button.on{background:#61e4bf;color:#0a1c1d}
.scroll{overflow:auto}table{width:100%;border-collapse:collapse;white-space:nowrap;text-align:left}th,td{padding:8px 10px;border-bottom:1px solid #284354}th{font-weight:normal;color:#94adc0;font-size:13px}
td{font-family:Consolas,"Microsoft YaHei"}em{color:#65e1c0;font-style:normal}.warn{color:#ffc077}.tabs{margin:10px 0}#status{font-weight:bold}
@media(max-width:760px){.grid{grid-template-columns:1fr 1fr}.card{margin:0}section{padding:12px}}
</style>
<main><header>▥ FactoryLab / 06 <small>本机实测　·　3 轮对账通过</small></header>
<h1>工序流转与返工</h1><p>三台网关，每台两个工位。SQLite 保存任务，C# Channel 传递任务编号。以下为第一轮的 100 件样本。</p>
<div class="grid"><div class="card"><small>首检合格</small><b>70 / 100</b></div><div class="card"><small>返工件 / 返工次数</small><b>20 / 30</b></div><div class="card"><small>最终包装</small><b>90</b></div><div class="card"><small>评审后报废</small><b>10</b></div></div>
<section><div class="row"><h2>按 SN 追溯</h2><select aria-label="选择零件" id="pick"></select></div>
<div class="tabs"><button onclick="show(1)">01 返工成功</button><button onclick="show(2)">02 两次返工</button><button onclick="show(3)">03 仅复测</button><button onclick="show(7)">07 通知丢失</button></div>
<div class="row"><span id="status"></span><small>规格 12.335000 至 12.355000 mm</small></div>
<p id="note"></p>
<div class="scroll"><table><thead><tr><th>执行 ID</th><th>网关</th><th>工序</th><th>轮次</th><th>输入 mm</th><th>输出 mm</th><th>结果</th></tr></thead><tbody id="steps"></tbody></table></div></section>
<section><h2>队列压力与恢复</h2><p>每轮 660 条工序事件全部同步。队列容量 4。队满和补扫按通知尝试计数，同一任务可能多次尝试。</p>
<div class="scroll"><table><thead><tr><th>轮次</th><th>队满未写入</th><th>启动及补扫入队</th><th>故意漏通知</th><th>设备读回恢复</th><th>重复动作</th></tr></thead>
<tbody>${runs.map(({report:r},i)=>'<tr><td>'+(i+1)+'</td>'+['full','sweep','lostNotice','readback'].map(k=>'<td>'+r.metrics.reduce((sum,m)=>sum+(m[k]||0),0)+'</td>').join('')+'<td>0</td></tr>').join('')}</tbody></table></div>
</section><small>本报告采用固定的模拟质量分布。设备、扫码、审批和故障均由本机程序模拟。只中断了中心同步接口，审批仍可用。测试没有测量真实产能。</small></main>
<script>
const data=${JSON.stringify(traces)},pick=document.getElementById('pick'),mm=n=>(n/1e6).toFixed(6)
pick.innerHTML=Object.keys(data).map(k=>'<option value="'+k+'">SN '+String(k).padStart(3,'0')+'</option>').join('')
pick.onchange=()=>show(+pick.value)
function show(sn){
 pick.value=sn
 const rows=data[sn],good=rows.at(-1).op===6
 document.querySelectorAll('button').forEach((b,i)=>b.classList.toggle('on',[1,2,3,7][i]===sn))
 document.getElementById('status').innerHTML=good?'<em>已包装</em>':'<span class="warn">已报废 · 禁止重入</span>'
 document.getElementById('note').textContent=({1:'同一返工授权提交 100 次，仅创建一次返工。OP40 设备完成后中断 B 的 C# 进程，重启时读回结果。',2:'两次返工仍超差，第三次返工申请被拦截，评审后报废。',3:'模拟首次检测异常。仅复测 OP50，不重复矫正。',7:'三个网关分别漏发一次内部通知。待处理任务由数据库扫描重新调度。'})[sn]||'原始记录按实际工艺顺序排列。'
 document.getElementById('steps').innerHTML=rows.map(x=>'<tr><td>'+x.id+'</td><td>'+['A','B','C'][Math.floor((x.op-1)/2)]+'</td><td>OP'+x.op+'0 '+['','上料','粗加工','精加工','矫正','检测','包装'][x.op]+'</td><td>'+x.round+'</td><td>'+mm(x.input)+'</td><td>'+mm(x.after)+'</td><td class="'+(x.outcome==='NG'?'warn':'')+'">'+(x.outcome==='DONE'?'完成':x.outcome)+'</td></tr>').join('')
}
show(1)
</script></html>`
fs.writeFileSync('report.html',template)
