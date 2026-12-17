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
    static async Task<byte[]> Exchange(int op,int token,int before,bool write){
        using var timeout=new CancellationTokenSource(1200);
        var ct=timeout.Token;
        using var tcp=new TcpClient();
        await tcp.ConnectAsync("127.0.0.1",19420+op,ct);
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
        }
        if(BinaryPrimitives.ReadUInt16BigEndian(read.AsSpan(9))!=token||
           BinaryPrimitives.ReadUInt16BigEndian(read.AsSpan(11))!=op||
           BinaryPrimitives.ReadInt32BigEndian(read.AsSpan(13))!=before)throw new InvalidDataException();
        return BinaryPrimitives.ReadInt32BigEndian(read.AsSpan(17));
    }
    public static async Task Run(){
        var channel=Channel.CreateBounded<int[]>(64);
        var worker=Task.Run(async ()=>{
            await foreach(var args in channel.Reader.ReadAllAsync()){
                var output=new List<int>();
                for(int i=1;i<=3;i++){
                    int retry=0;
                    while(true){
                        try{output.Add(await Execute((args[0]-1)*3+i,args[1],args[2]));break;}
                        catch(Exception){
                            if(++retry>4){Console.WriteLine("UNKNOWN");goto next;}
                            await Task.Delay(100);
                        }
                    }
                }
                Console.WriteLine(string.Join(",",output));
                next: continue;
            }
        });
        Console.WriteLine("READY");
        string line;
        while((line=Console.ReadLine())!=null)await channel.Writer.WriteAsync(line.Split(',').Select(int.Parse).ToArray());
        channel.Writer.Complete();
        await worker;
    }
}
