// Grafana supplies the shared React runtime and the SDK through its AMD loader.
declare function define(modules: string[], factory: (...modules:any[])=>object): void;
define(['react','@grafana/data','@grafana/runtime','@grafana/ui'], (React, data, runtime, ui) => {
  const h = React.createElement;
  const row = {display:'flex', gap:'12px', alignItems:'end', flexWrap:'wrap', marginBottom:'12px'};
  const field = (label:string, child:any) => h('label',{style:{minWidth:180,flex:1}},h('div',{style:{marginBottom:5}},label),child);
  const input = (value:string, change:(value:string)=>void, placeholder='', type='text') =>
    h(ui.Input,{value:value??'',type,placeholder,onChange:(e:any)=>change(e.target.value)});
  const toggle = (label:string, checked:boolean, change:(v:boolean)=>void)=>
    h('label',{style:{display:'flex',gap:8,alignItems:'center',marginBottom:10}},
      h('input',{type:'checkbox',checked:!!checked,onChange:(e:any)=>change(e.target.checked)}),label);

  class DataSource extends runtime.DataSourceWithBackend {
    getDefaultQuery() {return {operation:'avg',fields:[],groupBy:[]};}
  }
  function ConfigEditor({options:o,onOptionsChange:set}:any) {
    const patch=(json:object)=>set({...o,jsonData:{...o.jsonData,...json}});
    return h('div',null,
      h('h3',null,'Connection'),
      h('div',{style:row},
        field('BreakTest DB URL',input(o.url,v=>set({...o,url:v}),'https://database.example.org')),
        field('Allowed datasets',input(o.jsonData.datasets,v=>patch({datasets:v}),'monitoring,wan_replay'))),
      field('Bearer token', h(ui.SecretInput,{
        isConfigured:!!o.secureJsonFields?.token,value:o.secureJsonData?.token??'',
        onChange:(e:any)=>set({...o,secureJsonData:{...o.secureJsonData,token:e.target.value}}),
        onReset:()=>set({...o,secureJsonFields:{...o.secureJsonFields,token:false},secureJsonData:{...o.secureJsonData,token:''}})
      })),
      h('p',null,'Use a read-only server. The first dataset is the default for new queries.'),
      toggle('Request gzip compression from BreakTest DB',o.jsonData.compression,v=>patch({compression:v})),
      h('p',null,'Small responses may be returned uncompressed. Check encoding and wireBytes in the frame metadata.'));
  }

  function Editor({query:q,onChange:set,onRunQuery:run}:any) {
    const patch=(delta:object)=>set({...q,...delta});
    const list=(key:string,hint:string)=>input((q[key]||[]).join(','),v=>patch({[key]:v?v.split(',').map(x=>x.trim()):[]}),hint);
    const [error,setError]=React.useState('');
    const counter=['latestRate','dayIncrease','positiveRate','dailySum'].includes(q.mode);
    return h('div',null,
      h('div',{style:row},
        field('Dataset',input(q.dataset,v=>patch({dataset:v}),'Default')),
        field('Table',input(q.table,v=>patch({table:v}),'cpu')),
        field('Mode',h(ui.Select,{value:q.mode||'aggregate',options:['aggregate','gauge','positiveRate','dayIncrease','latestRate','dailySum'].map(value=>({value,label:value})),onChange:(x:any)=>patch({mode:x.value})}))),
      counter ? h('p',null,'Requires a dedicated time_us, rx, tx counter table. Daily history uses Europe/Amsterdam.') :
      h('div',{style:row},
        field('Operation',h(ui.Select,{value:q.operation||'avg',isDisabled:q.mode==='gauge',options:['avg','min','max','count','sum','rate','delta','first','last'].map(value=>({value,label:value})),onChange:(x:any)=>patch({operation:x.value})})),
        field('Fields',list('fields','usage_idle')),
        field('Group by',list('groupBy','host,cpu'))),
      h('div',{style:row},
        field('Interval in ms',input(q.intervalMsOverride||'',v=>patch({intervalMsOverride:Number(v)}),'Auto','number')),
        field('Legends',list('legends','{{group}} rx,{{group}} tx'))),
      !counter && field('Filters (JSON array)',h(ui.Input,{defaultValue:JSON.stringify(q.filters||[]),onChange:(e:any)=>{
        try{const filters=JSON.parse(e.target.value||'[]');if(!Array.isArray(filters))throw Error();setError('');patch({filters});}
        catch{setError('Enter an array such as [["host","eq","web"]].');}
      }})),
      error && h('p',{role:'alert'},error),
      !counter && toggle('Show 100 minus the value',q.complement,v=>patch({complement:v})),
      h(ui.Button,{onClick:()=>run(),disabled:!!error,size:'sm'},'Run query'));
  }
  return {plugin:new data.DataSourcePlugin(DataSource).setConfigEditor(ConfigEditor).setQueryEditor(Editor)};
});
