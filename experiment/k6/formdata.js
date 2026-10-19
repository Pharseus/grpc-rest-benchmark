/*
 * FormData polyfill for k6
 * Copyright (C) 2021 Load Impact
 * License: MIT
 *
 * This simplifies the creation of multipart/form-data requests from k6 scripts.
 * It was adapted from the original version by Rob Wu to remove references of
 * XMLHttpRequest and File related code which isn't supported in k6.
 **/

if (exports.FormData) {
  // Don't replace FormData if it already exists
  return;
}

// Export variable to the global scope
exports.FormData = FormData;

function FormData() {
  if (!(this instanceof FormData)) return new FormData();
  this.boundary = '------RWWorkerFormDataBoundary' + Math.random().toString(36);
  this.parts = [];

  this.__toByteArray = function(inp) {
    var arr = [];
    var i = 0, len;
    if (typeof inp === 'string') {
      for (len = inp.length; i < len; ++i)
        arr.push(inp.charCodeAt(i) & 0xff);
    } else if (inp && inp.byteLength) {
      if (!('byteOffset' in inp))
        inp = new Uint8Array(inp);
      for (len = inp.byteLength; i < len; ++i)
        arr.push(inp[i] & 0xff);
    }
    return arr;
  };
}

FormData.prototype.append = function(fieldName, data) {
  if (arguments.length < 2) {
    throw new SyntaxError('Not enough arguments');
  }
  var file = data;
  if (typeof data === 'string') {
    file = {data: data, content_type: 'text/plain'};
  }
  this.parts.push({field: fieldName, file: file});
};

FormData.prototype.body = function() {
  var body = [];
  var barr = this.__toByteArray('--' + this.boundary + '\r\n');
  for (var i = 0; i < this.parts.length; i++) {
    Array.prototype.push.apply(body, barr);
    var p = this.parts[i];
    var cd = 'Content-Disposition: form-data; name="' + p.field + '"';
    if (p.file.filename) {
      cd += '; filename="' + p.file.filename.replace(/"/g, '%22') + '"';
    }
    cd += '\r\nContent-Type: '
      + (p.file.content_type || 'application/octet-stream')
      + '\r\n\r\n';
    Array.prototype.push.apply(body, this.__toByteArray(cd));
    var data = Array.isArray(p.file.data) ? p.file.data : this.__toByteArray(p.file.data);
    Array.prototype.push.apply(body, data);
    Array.prototype.push.apply(body, this.__toByteArray('\r\n'));
  }
  Array.prototype.push.apply(body, this.__toByteArray('--' + this.boundary + '--\r\n'));
  return new Uint8Array(body).buffer;
};
