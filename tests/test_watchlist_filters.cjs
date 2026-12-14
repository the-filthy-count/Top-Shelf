const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync('static/performer-watchlist.js', 'utf8');
const context = {};
vm.runInNewContext(source.slice(source.indexOf('  const selected'), source.indexOf('  const host')) + `
  this.filter = (row, name='', database='', state='') => {
    nameSearch=name; databaseFilter=database; listFilter=state; return visibleRow(row);
  };`, context);
const row = {name:'Émma Smith', aliases:['Other Name'], candidates:[], linked_profiles:{}};

test('Coomer suggestions and saved links are discoverable without confirming identity', () => {
  const suggested = {...row,candidates:[{source:'Coomer',id:'creator'}]};
  assert.equal(context.filter(suggested, '', 'Coomer'), true);
  assert.equal(context.filter(suggested, '', 'Coomer', 'no-links'), true);
  assert.equal(context.filter(suggested, '', '', 'review'), false);
  assert.equal(context.filter({...row,linked_profiles:{Coomer:{source:'Coomer',id:'creator'}}}, '', 'Coomer'), true);
  assert.equal(context.filter(row, '', 'Coomer'), false);
});

test('name search supports aliases, case, accents and combined filters', () => {
  assert.equal(context.filter(row, 'EMMA'), true);
  assert.equal(context.filter(row, 'other name'), true);
  assert.equal(context.filter(row, 'different'), false);
  assert.equal(context.filter(row, '   '), true);
  assert.equal(context.filter(row, 'Emma', 'Coomer'), false);
});

test('no database links checks saved profiles, not unconfirmed suggestions', () => {
  assert.equal(context.filter({...row,candidates:[{source:'TPDB',id:'1'}]}, '', '', 'no-links'), true);
  for (const source of ['TPDB','StashDB','FansDB','JAVStash','IAFD']) {
    assert.equal(context.filter({...row,linked_profiles:{[source]:{source,id:'1'}}}, '', '', 'no-links'), false);
  }
  assert.equal(context.filter({...row,confirmed:{source:'TPDB',id:'1'}}, '', '', 'no-links'), false);
  assert.equal(context.filter({...row,library_profile:{source:'FansDB',id:'1'}}, '', '', 'no-links'), false);
  assert.equal(context.filter({...row,linked_profiles:{Coomer:{source:'Coomer',id:'1'}}}, '', '', 'no-links'), true);
});

test('database filters include confirmed profiles after suggestions are cleared', () => {
  const linked = {...row, confirmed:{source:'TPDB',id:'1',name:'Canonical Name',aliases:['Saved Alias']}};
  assert.equal(context.filter(linked, 'Saved Alias', 'TPDB'), true);
  assert.equal(context.filter(linked, 'Canonical', 'TPDB'), true);
});
