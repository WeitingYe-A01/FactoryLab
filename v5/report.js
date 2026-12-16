const fs=require('node:fs')
process.chdir(__dirname)
const runs=JSON.parse(fs.readFileSync('verified.json'))
const labels=['实验启动','中心在线，5 件完成全流程','强制中断，设备已执行第 12 件，网关尚未提交','损坏的生产包被拒绝','网关 A 独立重启，13 件等待设备接入','C 不可达，B 保留待交接任务','号段、工序、交接凭证、指令冲突检查通过','离线完成全部工序，积压 165 条','中心恢复，180 条履历全部确认']
const mm=x=>(x/1e6).toFixed(6)
const html=`<!doctype html><html lang="zh-CN"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>FactoryLab V5 | 离线恢复验证</title>
<style>body{max-width:960px;margin:36px auto;padding:0 5%;background:#0b141e;color:#edf5f9;font:16px/1.7 "Microsoft Yahei",sans-serif}strong,summary{color:#6ee9c7}section,details{padding:20px;background:#132333;border:1px solid #2c4458;border-radius:12px;margin:14px 0}summary{cursor:pointer}code{color:#8bc8ff}small{color:#acc2d4;overflow-wrap:anywhere}table{width:100%;text-align:left;font-size:14px}td,th{border-bottom:1px solid #314557;padding:6px 0}h2{font-size:18px}h1{line-height:1.3}</style>
<strong>FactoryLab　/　V5　·　本机实验报告</strong><h1>跨网关交接与离线重启</h1>
<section><strong>3 轮通过　·　180 件　·　540 条工序事件</strong><br>三轮逐件核对，缺失 0，重复动作 0。每轮先在线完成 5 件，再关闭中心，强制终止全部网关与模拟设备。恢复后不依赖中心即可生产，中心上线后自动补传。</section>
<h2>第 12 件 · 在 B 工序动作完成、网关提交前中断</h2>
<table><tr><th>工序</th><th>输入 mm</th><th>输出 mm</th><th>执行次数</th></tr>${runs[0].audit.trace.map(x=>'<tr><td>'+['','A 初加工','B 矫正','C 检测'][x.i]+'</td><td>'+mm(x.before)+'</td><td>'+mm(x.after)+'</td><td>1</td></tr>').join('')}</table>
<h2>逐轮时间线</h2>${runs.map(({timeline,audit,run},i)=>'<details '+(i===0?'open':'')+'><summary>第 '+(i+1)+' 轮　'+audit.ok+' 合格　'+audit.ng+' 超差　·　展开查看</summary><small>'+run+'</small>'+timeline.map((x,j)=>'<div><code>+'+(x.ms/1000).toFixed(3)+' s</code>　'+labels[j]+(j===5?'（'+x.data+' 件）':'')+'</div>').join('')+'<p>设备结果读回恢复 '+audit.counters[1].recoveredByRead+' 次，交接重复回执处理 '+audit.counters[2].replayedTransfer+' 次。</p></details>').join('')}
<small>仅使用本地回环 TCP 与 SQLite。设备实现了部分 Modbus TCP 功能，保留每件执行结果。实验采用进程强制中断，未测试真实断电、物理设备、现场总线或生产安全。时间线包含脚本调度，不能作为生产节拍。</small></html>`
fs.writeFileSync('report.html',html)
