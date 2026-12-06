const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm');
const source=fs.readFileSync('static/favourites.js','utf8');
const extract=name=>source.match(new RegExp('  function '+name+'\\([^]*?\\n  }'))[0];
test('name collision warns without treating an unlinked source profile as the same person',()=>{
 const ctx={_rowsPerf:[{id:1,folder_name:'Example Name',match_tpdb_id:'known'}],_rowsStudio:[],_rowsMovie:[]};
 vm.createContext(ctx);vm.runInContext(extract('_favSearchNameInLibrary')+'\n'+extract('_favSearchMatchLibraryRow'),ctx);
 const hit={name:' example name ',source:'TPDB',id:'different'};
 assert.equal(ctx._favSearchNameInLibrary(hit,'performer'),true);
 assert.equal(ctx._favSearchMatchLibraryRow(hit,'performer'),null);
 assert.equal(ctx._favSearchMatchLibraryRow({...hit,id:'known'},'performer').id,1);
 assert.equal(ctx._favSearchNameInLibrary({...hit,name:'Another Name'},'performer'),false);
});
