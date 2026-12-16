using System;
using System.IO;
using System.Text;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using System.Net.Sockets;
using System.Collections.Generic;
using System.Threading.Channels;
using System.Runtime.InteropServices;
using System.Buffers.Binary;

public static partial class Gateway {
    const string Lib="winsqlite3.dll";
    [DllImport(Lib,CallingConvention=CallingConvention.Cdecl)]
    static extern int sqlite3_open(byte[] name,out IntPtr handle);
    [DllImport(Lib,CallingConvention=CallingConvention.Cdecl)]
    static extern IntPtr sqlite3_errmsg(IntPtr handle);
    [UnmanagedFunctionPointer(CallingConvention.Cdecl)]
    delegate int Callback(IntPtr arg,int count,IntPtr values,IntPtr names);
    [DllImport(Lib,CallingConvention=CallingConvention.Cdecl)]
    static extern int sqlite3_exec(IntPtr handle,byte[] sql,Callback cb,IntPtr arg,IntPtr err);
    static IntPtr handle;
    static readonly object serial=new object();
    static byte[] Utf(string s)=>Encoding.UTF8.GetBytes(s+"\0");
    static List<int[]> Sql(string sql){
        var result=new List<int[]>();
        Callback cb=(p,n,v,k)=>{
            var row=new int[n];
            for(int j=0;j<n;j++)int.TryParse(Marshal.PtrToStringUTF8(Marshal.ReadIntPtr(v,j*IntPtr.Size)),out row[j]);
            result.Add(row);return 0;
        };
        lock(serial){
            if(sqlite3_exec(handle,Utf(sql),cb,IntPtr.Zero,IntPtr.Zero)!=0){
                var error=Marshal.PtrToStringUTF8(sqlite3_errmsg(handle));
                sqlite3_exec(handle,Utf("ROLLBACK"),null,IntPtr.Zero,IntPtr.Zero);
                throw new Exception(error+" "+sql);
            }
        }
        return result;
    }
    static int first;
    static readonly Dictionary<int,Channel<int>> queues=new Dictionary<int,Channel<int>>();
    static readonly HashSet<int> scheduled=new HashSet<int>();
    static void Count(string name)=>Sql($"INSERT INTO metrics VALUES('{name}',1) ON CONFLICT(name) DO UPDATE SET n=n+1");
    static void Notify(int id,bool scan=false){
        lock(serial){
            if(!queues.TryGetValue(id%10,out var queue)||!scheduled.Add(id))return;
            if(!queue.Writer.TryWrite(id)){scheduled.Remove(id);Count("full");}
            else Count(scan?"sweep":"notify");
        }
    }
    static async Task<byte[]> Exchange(int op,int token,int before,bool write){
        using var timeout=new CancellationTokenSource(1200);
        var ct=timeout.Token;
        using var tcp=new TcpClient();
        await tcp.ConnectAsync("127.0.0.1",19010+op,ct);
        using var stream=tcp.GetStream();
        var buf=new byte[write?25:12];
        void Word(int offset,int value)=>BinaryPrimitives.WriteUInt16BigEndian(buf.AsSpan(offset),checked((ushort)value));
        Word(0,token);Word(4,buf.Length-6);buf[6]=(byte)op;buf[7]=(byte)(write?16:3);
        Word(8,write?0:token*6);Word(10,6);
        if(write){
            buf[12]=12;Word(13,token);Word(15,op);
            BinaryPrimitives.WriteInt32BigEndian(buf.AsSpan(17),before);
            BinaryPrimitives.WriteInt32BigEndian(buf.AsSpan(21),12345000);
        }
        await stream.WriteAsync(buf,ct);
        var answer=new byte[write?12:21];
        await stream.ReadExactlyAsync(answer,ct);
        if(!answer.AsSpan(0,7).SequenceEqual(new byte[]{buf[0],buf[1],0,0,0,(byte)(answer.Length-6),(byte)op})||
           answer[7]!=buf[7]||(write?!answer.AsSpan(8).SequenceEqual(buf.AsSpan(8,4)):answer[8]!=12))
            throw new InvalidDataException();
        return answer;
    }
    static async Task<int> Execute(int op,int token,int before){
        var read=await Exchange(op,token,before,false);
        if(BinaryPrimitives.ReadUInt16BigEndian(read.AsSpan(9))==0){
            await Exchange(op,token,before,true);
            read=await Exchange(op,token,before,false);
        }else Count("readback");
        if(BinaryPrimitives.ReadUInt16BigEndian(read.AsSpan(9))!=token||
           BinaryPrimitives.ReadUInt16BigEndian(read.AsSpan(11))!=op||
           BinaryPrimitives.ReadInt32BigEndian(read.AsSpan(13))!=before)throw new InvalidDataException();
        return BinaryPrimitives.ReadInt32BigEndian(read.AsSpan(17));
    }
    static async Task Worker(int op){
        await foreach(int id in queues[op].Reader.ReadAllAsync()){
            try{
                var task=Sql($"SELECT j.sn,j.round,j.input FROM jobs j JOIN arrivals a ON a.id=j.id AND a.sn=j.sn WHERE j.id={id} AND j.state='pending'");
                if(task.Count==0)continue;
                int sn=task[0][0],round=task[0][1],before=task[0][2],after;
                try{after=await Execute(op,id/10,before);}
                catch(Exception e) when(e is IOException || e is SocketException || e is OperationCanceledException){
                    Count("linkRetry");await Task.Delay(100);continue;
                }
                string result=op==5?(Math.Abs(after-12345000)>10000 || (sn%10==3&&round==0)?"NG":"OK"):"DONE";
                int next=Sql($"SELECT dest FROM route WHERE op={op} AND result='{result}'").Single()[0];
                string state=op==6?"finished":result=="NG"?"hold":next==op+1&&next%2==0?"local":"sending";
                string local=state=="local"?$"INSERT INTO jobs(id,sn,round,op,input,parent) VALUES({id+1},{sn},{round},{next},{after},{id});":"";
                Sql($@"BEGIN IMMEDIATE;
                UPDATE jobs SET state='{state}',output={after},result='{result}',dest={next} WHERE id={id};
                INSERT INTO outbox(id,sn,op,round,input,output,result) VALUES({id},{sn},{op},{round},{before},{after},'{result}');
                {local} COMMIT;");
                if(state=="local"){
                    if(sn==7){Count("lostNotice");}
                    else Notify(id+1);
                }
            }finally{lock(serial)scheduled.Remove(id);}
        }
    }
    static async Task Sweep(){
        while(true){
            await Task.Delay(120);
            foreach(var row in Sql("SELECT j.id FROM jobs j JOIN arrivals a ON a.id=j.id AND a.sn=j.sn WHERE state='pending' ORDER BY j.id"))
                Notify(row[0],true);
        }
    }
    static async Task Notices(){
        while(true){
            string s=await Console.In.ReadLineAsync();
            if(s==null)return;
            if(int.TryParse(s,out int id))Notify(id);
        }
    }
    public static async Task Run(string path,int gateway){
        if(sqlite3_open(Utf(path),out handle)!=0)throw new Exception("open");
        Sql("PRAGMA busy_timeout=5000;PRAGMA journal_mode=WAL;PRAGMA synchronous=FULL;");
        first=2*gateway-1;
        foreach(int op in new[]{first,first+1})queues[op]=Channel.CreateBounded<int>(
            new BoundedChannelOptions(4){SingleReader=true,SingleWriter=false,FullMode=BoundedChannelFullMode.Wait});
        Count("boot");
        foreach(var row in Sql("SELECT id FROM jobs WHERE state='pending' ORDER BY id"))Notify(row[0],true);
        Console.WriteLine("READY");
        var done=await Task.WhenAny(Worker(first),Worker(first+1),Sweep(),Task.Run(Notices));
        await done;
    }
}
