// Run after generating the standalone preview from the Casablanca archive.
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const html = fs.readFileSync('data/phase5/RainPulse.html', 'utf8');
const fields = {};
for (const id of ['from','to','region','severity','plot','stats','map','months','scores','reset']) {
  fields[id] = {value: ''};
}
const document = {getElementById: id => fields[id], querySelectorAll: () => Object.values(fields)};
fields.from.value = '2024-01-01';
fields.to.value = '2024-04-09';
fields.region.value = 'Casablanca-Settat';
vm.runInNewContext(html.split('<script>')[1].split('</script>')[0], {document}, {timeout: 5000});
assert.match(fields.stats.innerHTML, /Cell-days<\/small><b>900</);
assert.match(fields.stats.innerHTML, /Heavy cell-days<\/small><b>18</);
fields.from.value = '2024-03-27';
fields.from.onchange();
assert.match(fields.stats.innerHTML, /Cell-days<\/small><b>126</);
fields.severity.value = 'heavy';
fields.severity.onchange();
assert.match(fields.stats.innerHTML, /Cell-days<\/small><b>9</);
assert.match(fields.plot.innerHTML, /2024-03-30/);
fields.to.value = '2024-03-28';
fields.to.onchange();
assert.match(fields.plot.innerHTML, /No matching observations/);
console.log('Preview checks passed');
