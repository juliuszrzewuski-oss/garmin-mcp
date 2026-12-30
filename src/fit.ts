/** Read a bounded subset of native FIT activity messages in a Cloudflare Worker.
 * Protocol: https://developer.garmin.com/fit/protocol/
 * Field IDs/scales: https://github.com/garmin/fit-python-sdk/blob/main/garmin_fit_sdk/profile.py
 * Unknown/developer fields are skipped, not inferred. No coordinates are returned.
 */
const MAX_BYTES = 16 * 1024 * 1024;
const MAX_RECORDS = 100_000;
const FIT_EPOCH = 631065600;
function check(ok: unknown, why: string): asserts ok {
 if (!ok) throw new Error(`FIT: ${why}`);
}
function view(a: Uint8Array) { return new DataView(a.buffer, a.byteOffset, a.byteLength); }
function isFit(a: Uint8Array) { return a.length >= 12 && a[8]===46 && a[9]===70 && a[10]===73 && a[11]===84; }
function crc16(a: Uint8Array) { let crc=0; for(const b of a){crc^=b;for(let i=0;i<8;i++)crc=(crc&1)?(crc>>>1)^0xa001:crc>>>1;} return crc; }
function crc32(a: Uint8Array) { let crc=0xffffffff;for(const b of a){crc^=b;for(let i=0;i<8;i++)crc=(crc>>>1)^((crc&1)?0xedb88320:0);}return (crc^0xffffffff)>>>0; }
async function inflate(a: Uint8Array, format: "deflate-raw"|"gzip", expected?:number): Promise<Uint8Array> {
 const stream=new ReadableStream<Uint8Array>({start(c){c.enqueue(a);c.close();}}).pipeThrough(new DecompressionStream(format));
 const reader=stream.getReader();const parts:Uint8Array[]=[];let n=0;
 try {while(true){const {done,value}=await reader.read();if(done)break;n+=value.byteLength;if(n>MAX_BYTES || (expected!==undefined && n>expected)){await reader.cancel();throw new Error("FIT: decompressed size limit exceeded");}parts.push(value);}}
 finally{reader.releaseLock();}
 check(expected===undefined||n===expected,"archive size mismatch");const out=new Uint8Array(n);let off=0;for(const p of parts){out.set(p,off);off+=p.length;}return out;
}
/** Garmin can return an original FIT, a gzip stream, or a ZIP with one FIT entry. */
export async function extractFit(a:Uint8Array):Promise<Uint8Array>{
 check(a.length>=4&&a.length<=MAX_BYTES,"invalid archive size");if(isFit(a))return a;
 if(a[0]===31&&a[1]===139){const f=await inflate(a,"gzip");check(isFit(f),"gzip did not contain FIT");return f;}
 const d=view(a);check(d.getUint32(0,true)===0x04034b50,"unsupported download format");
 let e=-1;for(let i=a.length-22;i>=Math.max(0,a.length-65557);i--){if(d.getUint32(i,true)===0x06054b50&&i+22+d.getUint16(i+20,true)===a.length){e=i;break;}}
 check(e>=0,"ZIP directory missing");check(d.getUint16(e+4,true)===0&&d.getUint16(e+6,true)===0,"multi-disk ZIP unsupported");
 const count=d.getUint16(e+10,true),size=d.getUint32(e+12,true),start=d.getUint32(e+16,true);check(count<=1024&&count!==65535&&start+size<=e,"unsupported ZIP directory");
 let p=start;const files:{offset:number;compressed:number;uncompressed:number;method:number;crc:number;flags:number}[]=[];
 for(let i=0;i<count;i++){check(p+46<=start+size&&d.getUint32(p,true)===0x02014b50,"invalid ZIP entry");const nl=d.getUint16(p+28,true),xl=d.getUint16(p+30,true),cl=d.getUint16(p+32,true);check(p+46+nl+xl+cl<=start+size,"truncated ZIP entry");const name=new TextDecoder().decode(a.subarray(p+46,p+46+nl));if(/\.fit$/i.test(name))files.push({offset:d.getUint32(p+42,true),compressed:d.getUint32(p+20,true),uncompressed:d.getUint32(p+24,true),method:d.getUint16(p+10,true),crc:d.getUint32(p+16,true),flags:d.getUint16(p+8,true)});p+=46+nl+xl+cl;}
 check(files.length===1,"expected exactly one FIT file in archive");const f=files[0]!;const o=f.offset;check(!(f.flags&1)&&f.uncompressed<=MAX_BYTES&&o+30<=start&&d.getUint32(o,true)===0x04034b50,"invalid/encrypted FIT entry");
 const from=o+30+d.getUint16(o+26,true)+d.getUint16(o+28,true);check(from+f.compressed<=start,"truncated FIT entry");const payload=a.subarray(from,from+f.compressed);let out:Uint8Array;
 if(f.method===0)out=payload;else if(f.method===8)out=await inflate(payload,"deflate-raw",f.uncompressed);else throw new Error("FIT: unsupported ZIP compression");
 check(out.length===f.uncompressed&&crc32(out)===f.crc&&isFit(out),"ZIP FIT integrity check failed");return out;
}
type Field={id:number;size:number;type:number};
type Definition={global:number;little:boolean;fields:Field[];developerBytes:number};
type Values=Map<number,(number|null)[]>;
const sizes:Record<number,number>={0:1,1:1,2:1,3:2,4:2,5:4,6:4,8:4,9:8,10:1,11:2,12:4,13:1};
function values(d:DataView,p:number,f:Field,little:boolean):(number|null)[]{
 const t=f.type&31,s=sizes[t];if(!s||f.size%s)return [];const out:(number|null)[]=[];
 for(let i=0;i<f.size;i+=s){const o=p+i;let v:number;let invalid:number|undefined;
 switch(t){case 0:case 2:case 13:v=d.getUint8(o);invalid=255;break;case 1:v=d.getInt8(o);invalid=127;break;case 3:v=d.getInt16(o,little);invalid=32767;break;case 4:v=d.getUint16(o,little);invalid=65535;break;case 5:v=d.getInt32(o,little);invalid=2147483647;break;case 6:v=d.getUint32(o,little);invalid=4294967295;break;case 8:v=d.getFloat32(o,little);break;case 9:v=d.getFloat64(o,little);break;case 10:v=d.getUint8(o);invalid=0;break;case 11:v=d.getUint16(o,little);invalid=0;break;case 12:v=d.getUint32(o,little);invalid=0;break;default:return [];}
 out.push(v===invalid||!Number.isFinite(v)?null:v);}
 return out;
}
function num(v:Values,id:number,scale=1,offset=0){const n=v.get(id)?.[0];return n==null?undefined:n/scale-offset;}
function arr(v:Values,id:number,scale=1){return v.get(id)?.map(n=>n===null?null:n/scale);}
function time(t:number|undefined){return t===undefined||t<0x10000000?undefined:new Date((t+FIT_EPOCH)*1000).toISOString();}
/** FIT summary timestamps can disagree with the recorded start and elapsed duration. */
function summaryEndTime(v:Values,ts:number|undefined){
 const start=num(v,2),elapsed=num(v,7,1000),recorded=time(ts);
 const validStart=start!==undefined&&time(start)!==undefined;
 if(validStart&&elapsed!==undefined&&elapsed>=0){
  const expected=start+elapsed;
  // FIT timestamp/start_time are whole seconds; allow their rounding uncertainty.
  if(recorded===undefined||ts===undefined||ts<start||Math.abs(ts-expected)>1.5){
   return {endTime:time(expected),endTimeSource:"derived_from_start_elapsed",recordedTimestamp:recorded};
  }
 }
 if(recorded!==undefined&&(!validStart||ts!>=start))return {endTime:recorded,endTimeSource:"fit_timestamp"};
 return {recordedTimestamp:recorded};
}
function pace(speed:number|undefined){return speed!==undefined&&speed>0?Math.round(1000/speed*10)/10:undefined;}
function cadence(v:Values,id:number,fraction?:number){const n=num(v,id);return n===undefined?undefined:n+(fraction===undefined?0:num(v,fraction,128)??0);}
export function decodeFit(a:Uint8Array){
 check(isFit(a)&&a.length<=MAX_BYTES,"invalid FIT header");const d=view(a),h=a[0]!;check(h===12||h===14,"unsupported FIT header length");const end=h+d.getUint32(4,true);check(end+2===a.length,"FIT length mismatch or chained file");if(h===14&&d.getUint16(12,true)!==0)check(crc16(a.subarray(0,14))===0,"header CRC mismatch");check(crc16(a)===0,"file CRC mismatch");
 const defs=new Map<number,Definition>();let p=h,lastTime:number|undefined;let developerFieldsSkipped=false;
 const records:Record<string,number|string|undefined>[]=[];const laps:Record<string,unknown>[]=[];const sessions:Record<string,unknown>[]=[];const events:Record<string,unknown>[]=[];const zones:Record<string,unknown>[]=[];
 const wanted=new Set([18,19,20,21,216]);
 while(p<end){const head=a[p++]!,compressed=Boolean(head&128),local=compressed?(head>>>5)&3:head&15;
 if(!compressed&&(head&64)){check(p+5<=end,"truncated definition");p++;const arch=a[p++]!;check(arch===0||arch===1,"invalid architecture");const little=arch===0,global=d.getUint16(p,little);p+=2;const n=a[p++]!;check(p+3*n<=end,"truncated field definition");const fields:Field[]=[];for(let j=0;j<n;j++){fields.push({id:a[p]!,size:a[p+1]!,type:a[p+2]!});p+=3;}let developerBytes=0;if(head&32){check(p<end,"truncated developer field count");const nd=a[p++]!;check(p+3*nd<=end,"truncated developer field definitions");for(let j=0;j<nd;j++){developerBytes+=a[p+1]!;p+=3;}developerFieldsSkipped ||= nd>0;}
 check(fields.reduce((n,f)=>n+f.size,developerBytes)>0,"empty definition");defs.set(local,{global,little,fields,developerBytes});continue;}
 const def=defs.get(local);check(def,"data message has no definition");const v:Values=new Map();let stamp:number|undefined;
 if(compressed){check(lastTime!==undefined&&def.fields[0]?.id===253&&def.fields[0]?.size===4,"invalid compressed timestamp");const delta=head&31;stamp=lastTime-lastTime%32+delta;if(stamp<lastTime)stamp+=32;}
 for(let j=0;j<def.fields.length;j++){const f=def.fields[j]!;if(compressed&&j===0){v.set(253,[stamp!]);continue;}check(p+f.size<=end,"truncated data message");if(wanted.has(def.global)||f.id===253)v.set(f.id,values(d,p,f,def.little));p+=f.size;}
 check(p+def.developerBytes<=end,"truncated developer data");p+=def.developerBytes;const ts=num(v,253);if(ts!==undefined)lastTime=ts;
 if(def.global===20){check(records.length<MAX_RECORDS,"too many records");const speed=num(v,73,1000)??num(v,6,1000);records.push({timestamp:time(ts),fitTimestamp:ts,distanceM:num(v,5,100),speedMps:speed,paceSecPerKm:pace(speed),heartRate:num(v,3),powerW:num(v,7),cadenceCyclesPerMin:num(v,52,256)??cadence(v,4,53),altitudeM:num(v,78,5,500)??num(v,2,5,500),verticalOscillationMm:num(v,39,10),groundContactTimeMs:num(v,41,10),temperatureC:num(v,13)});}
 else if(def.global===19){check(laps.length<10000,"too many laps");const speed=num(v,110,1000)??num(v,13,1000);laps.push({index:laps.length+1,startTime:time(num(v,2)),...summaryEndTime(v,ts),elapsedSec:num(v,7,1000),timerSec:num(v,8,1000),distanceM:num(v,9,100),avgSpeedMps:speed,avgPaceSecPerKm:pace(speed),maxSpeedMps:num(v,111,1000)??num(v,14,1000),avgHR:num(v,15),maxHR:num(v,16),avgCadenceCyclesPerMin:num(v,17),maxCadenceCyclesPerMin:num(v,18),avgPowerW:num(v,19),maxPowerW:num(v,20),ascentM:num(v,21),descentM:num(v,22),intensityCode:num(v,23),lapTriggerCode:num(v,24),sportCode:num(v,25),workoutStepIndex:num(v,71),timeInHrZonesSec:arr(v,57,1000)});}
 else if(def.global===18){check(sessions.length<1000,"too many sessions");const speed=num(v,124,1000)??num(v,14,1000);sessions.push({startTime:time(num(v,2)),...summaryEndTime(v,ts),sportCode:num(v,5),subSportCode:num(v,6),elapsedSec:num(v,7,1000),timerSec:num(v,8,1000),distanceM:num(v,9,100),avgSpeedMps:speed,avgHR:num(v,16),maxHR:num(v,17),avgPowerW:num(v,20),timeInHrZonesSec:arr(v,65,1000)});}
 else if(def.global===21&&num(v,0)===0){check(events.length<10000,"too many timer events");events.push({timestamp:time(ts),fitTimestamp:ts,eventTypeCode:num(v,1)});}
 else if(def.global===216){check(zones.length<10000,"too many zone messages");zones.push({referenceMessage:num(v,0),referenceIndex:num(v,1),timeInHrZonesSec:arr(v,2,1000)});}
 }
 check(records.length>0||laps.length>0||sessions.length>0,"no activity messages decoded");return {records,laps,sessions,timerEvents:events,zoneMessages:zones,developerFieldsSkipped,notes:["Native FIT fields; absent measurements are not estimated. Lap/session endTime may be derived from startTime and elapsedSec if the recorded timestamp is missing or inconsistent; endTimeSource identifies the source and recordedTimestamp preserves any inconsistent original timestamp. Cadence is FIT cycles/min, not automatically steps/min. Zone array indexes are as stored, not inferred current zone boundaries. Timer events identify pauses. GPS coordinates and developer fields are omitted."]};
}
export async function decodeActivityFile(a:Uint8Array){return decodeFit(await extractFit(a));}
