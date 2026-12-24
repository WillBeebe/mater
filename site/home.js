/* BEGIN faric app -experimental-app -profile js -global __materHomeDemo home_demo.fari */
// Source SHA256: 2d4f6490c39eb4c678193c583641910130593189b77b712549faf189d8eb1438
(function (globalScope) {
'use strict';

const _FARI_BRAND = Symbol("fari.brand");
const _FARI_VARIANT = Symbol("fari.variant");
function _fariBrand(kind, obj) {
  Object.defineProperty(obj, _FARI_BRAND, { value: kind });
  return obj;
}
function _fariBrandOf(v) {
  return (v !== null && typeof v === "object") ? v[_FARI_BRAND] : undefined;
}
function _fariChoiceBrand(vname, obj) {
  Object.defineProperty(obj, _FARI_VARIANT, { value: vname });
  return _fariBrand("choice", obj);
}
function _fariChoiceVariant(v) {
  if (v === null || typeof v !== "object") return undefined;
  return typeof v[_FARI_VARIANT] === "string" ? v[_FARI_VARIANT] : v.tag;
}

class FariRuntimeError extends Error {
  constructor(code, message) {
    super(String(message));
    this.name = "FariRuntimeError";
    this.code = String(code);
  }
}

class _FariPropagate {
  constructor(error) {
    this.error = error;
  }
}

function _fariFail(code, message) {
  throw new FariRuntimeError(code, message);
}

// --- Pure ES2022 strict UTF-8 codec & Unicode scalar helpers ---
function _fariUtf8Encode(str) {
  if (typeof str !== "string") _fariFail("F5-TYPE", "expected string");
  const out = [];
  for (let i = 0; i < str.length; i++) {
    let cp = str.charCodeAt(i);
    if (cp >= 0xd800 && cp <= 0xdbff) {
      if (i + 1 >= str.length) _fariFail("F5-UTF8", "unpaired high surrogate in string");
      const lo = str.charCodeAt(i + 1);
      if (lo < 0xdc00 || lo > 0xdfff) _fariFail("F5-UTF8", "invalid surrogate pair in string");
      cp = 0x10000 + ((cp - 0xd800) << 10) + (lo - 0xdc00);
      i++;
    } else if (cp >= 0xdc00 && cp <= 0xdfff) {
      _fariFail("F5-UTF8", "unpaired low surrogate in string");
    }
    if (cp <= 0x7f) {
      out.push(cp);
    } else if (cp <= 0x7ff) {
      out.push(0xc0 | (cp >> 6), 0x80 | (cp & 0x3f));
    } else if (cp <= 0xffff) {
      out.push(0xe0 | (cp >> 12), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f));
    } else {
      out.push(0xf0 | (cp >> 18), 0x80 | ((cp >> 12) & 0x3f), 0x80 | ((cp >> 6) & 0x3f), 0x80 | (cp & 0x3f));
    }
  }
  return new Uint8Array(out);
}

function _fariUtf8DecodeStrict(bytes) {
  if (!(bytes instanceof Uint8Array)) return null;
  let out = "";
  let i = 0;
  while (i < bytes.length) {
    const b0 = bytes[i];
    if (b0 <= 0x7f) {
      out += String.fromCharCode(b0);
      i++;
    } else if (b0 >= 0xc2 && b0 <= 0xdf) {
      if (i + 1 >= bytes.length) return null;
      const b1 = bytes[i + 1];
      if ((b1 & 0xc0) !== 0x80) return null;
      out += String.fromCharCode(((b0 & 0x1f) << 6) | (b1 & 0x3f));
      i += 2;
    } else if (b0 >= 0xe0 && b0 <= 0xef) {
      if (i + 2 >= bytes.length) return null;
      const b1 = bytes[i + 1], b2 = bytes[i + 2];
      if ((b1 & 0xc0) !== 0x80 || (b2 & 0xc0) !== 0x80) return null;
      if (b0 === 0xe0 && b1 < 0xa0) return null;
      if (b0 === 0xed && b1 >= 0xa0) return null;
      const cp = ((b0 & 0x0f) << 12) | ((b1 & 0x3f) << 6) | (b2 & 0x3f);
      out += String.fromCharCode(cp);
      i += 3;
    } else if (b0 >= 0xf0 && b0 <= 0xf4) {
      if (i + 3 >= bytes.length) return null;
      const b1 = bytes[i + 1], b2 = bytes[i + 2], b3 = bytes[i + 3];
      if ((b1 & 0xc0) !== 0x80 || (b2 & 0xc0) !== 0x80 || (b3 & 0xc0) !== 0x80) return null;
      if (b0 === 0xf0 && b1 < 0x90) return null;
      if (b0 === 0xf4 && b1 > 0x8f) return null;
      const cp = ((b0 & 0x07) << 18) | ((b1 & 0x3f) << 12) | ((b2 & 0x3f) << 6) | (b3 & 0x3f);
      out += String.fromCodePoint(cp);
      i += 4;
    } else {
      return null;
    }
  }
  return out;
}

function _fariScalars(str) {
  const res = [];
  for (let i = 0; i < str.length; i++) {
    const cp = str.codePointAt(i);
    res.push(cp);
    if (cp > 0xffff) i++;
  }
  return res;
}

// --- Fixed-width integer arithmetic (checked / saturating / exact) ---
const _FARI_INT_LIMITS = {
  Int8:   { bits: 8n,  signed: true,  isBig: false, min: -128n, max: 127n },
  Int16:  { bits: 16n, signed: true,  isBig: false, min: -32768n, max: 32767n },
  Int32:  { bits: 32n, signed: true,  isBig: false, min: -2147483648n, max: 2147483647n },
  Int64:  { bits: 64n, signed: true,  isBig: true,  min: -9223372036854775808n, max: 9223372036854775807n },
  UInt8:  { bits: 8n,  signed: false, isBig: false, min: 0n, max: 255n },
  UInt16: { bits: 16n, signed: false, isBig: false, min: 0n, max: 65535n },
  UInt32: { bits: 32n, signed: false, isBig: false, min: 0n, max: 4294967295n },
  UInt64: { bits: 64n, signed: false, isBig: true,  min: 0n, max: 18446744073709551615n },
};

function _fariAsBigInt(kind, v) {
  if (typeof v === "bigint") return v;
  if (typeof v === "number") {
    if (!Number.isFinite(v) || !Number.isInteger(v)) _fariFail("F5-ARITH", "expected integer for " + kind);
    return BigInt(v);
  }
  _fariFail("F5-TYPE", "expected integer value for " + kind);
}

function _fariFitInt(kind, big, policy) {
  const lim = _FARI_INT_LIMITS[kind];
  if (!lim) _fariFail("F5-TYPE", "unknown integer kind " + kind);
  if (big < lim.min || big > lim.max) {
    if (policy === "saturating") {
      big = big < lim.min ? lim.min : lim.max;
    } else {
      _fariFail("F5-ARITH-OVERFLOW", kind + " overflow: " + big.toString());
    }
  }
  return lim.isBig ? big : Number(big);
}

function _fariIntAdd(kind, a, b, pol) { return _fariFitInt(kind, _fariAsBigInt(kind, a) + _fariAsBigInt(kind, b), pol); }
function _fariIntSub(kind, a, b, pol) { return _fariFitInt(kind, _fariAsBigInt(kind, a) - _fariAsBigInt(kind, b), pol); }
function _fariIntMul(kind, a, b, pol) { return _fariFitInt(kind, _fariAsBigInt(kind, a) * _fariAsBigInt(kind, b), pol); }
function _fariIntDiv(kind, a, b, pol) {
  const ba = _fariAsBigInt(kind, a), bb = _fariAsBigInt(kind, b);
  if (bb === 0n) _fariFail("F5-DIV-ZERO", "division by zero");
  if (pol === "exact" && (ba % bb) !== 0n) {
    _fariFail("F5-ARITH-OVERFLOW", "inexact integer division under exact policy");
  }
  return _fariFitInt(kind, ba / bb, pol);
}
function _fariIntMod(kind, a, b, pol) {
  const ba = _fariAsBigInt(kind, a), bb = _fariAsBigInt(kind, b);
  if (bb === 0n) _fariFail("F5-DIV-ZERO", "modulo by zero");
  const lim = _FARI_INT_LIMITS[kind];
  if (lim && lim.signed && ba === lim.min && bb === -1n && pol !== "saturating") {
    return _fariFitInt(kind, 0n, pol);
  }
  return _fariFitInt(kind, ba % bb, pol);
}
function _fariIntNeg(kind, a, pol) {
  const lim = _FARI_INT_LIMITS[kind];
  if (!lim || !lim.signed) _fariFail("F5-TYPE", "cannot negate unsigned " + kind);
  return _fariFitInt(kind, -_fariAsBigInt(kind, a), pol);
}
function _fariIntAbs(kind, a, pol) {
  const lim = _FARI_INT_LIMITS[kind];
  if (!lim || !lim.signed) _fariFail("F5-TYPE", "abs requires signed int, got " + kind);
  const ba = _fariAsBigInt(kind, a);
  return _fariFitInt(kind, ba < 0n ? -ba : ba, pol);
}
function _fariBitWrap(kind, big) {
  const lim = _FARI_INT_LIMITS[kind];
  const wrapped = lim.signed ? BigInt.asIntN(Number(lim.bits), big) : BigInt.asUintN(Number(lim.bits), big);
  return lim.isBig ? wrapped : Number(wrapped);
}
function _fariBitAnd(kind, a, b) { return _fariBitWrap(kind, _fariAsBigInt(kind, a) & _fariAsBigInt(kind, b)); }
function _fariBitOr(kind, a, b)  { return _fariBitWrap(kind, _fariAsBigInt(kind, a) | _fariAsBigInt(kind, b)); }
function _fariBitXor(kind, a, b) { return _fariBitWrap(kind, _fariAsBigInt(kind, a) ^ _fariAsBigInt(kind, b)); }
function _fariBitNot(kind, a)    { return _fariBitWrap(kind, ~_fariAsBigInt(kind, a)); }
function _fariBitShl(kind, a, s) {
  const lim = _FARI_INT_LIMITS[kind];
  const bs = _fariAsBigInt(kind, s);
  if (bs < 0n || bs >= lim.bits) _fariFail("F5-ARITH-OVERFLOW", "shift out of range for " + kind);
  return _fariBitWrap(kind, _fariAsBigInt(kind, a) << bs);
}
function _fariBitShr(kind, a, s) {
  const lim = _FARI_INT_LIMITS[kind];
  const bs = _fariAsBigInt(kind, s);
  if (bs < 0n || bs >= lim.bits) _fariFail("F5-ARITH-OVERFLOW", "shift out of range for " + kind);
  const ba = lim.signed ? BigInt.asIntN(Number(lim.bits), _fariAsBigInt(kind, a)) : BigInt.asUintN(Number(lim.bits), _fariAsBigInt(kind, a));
  return _fariBitWrap(kind, ba >> bs);
}
function _fariFloatGuard(x, nanPol, infPol) {
  if (typeof x !== "number") _fariFail("F5-TYPE", "expected float64");
  if (Number.isNaN(x)) {
    if (nanPol === "reject") _fariFail("F5-FLOAT", "NaN rejected by Float64Policy");
    if (nanPol === "canonical") return Number.NaN;
    return x;
  }
  if (!Number.isFinite(x)) {
    if (infPol === "reject") _fariFail("F5-FLOAT", "Infinity rejected by Float64Policy");
    return x;
  }
  return x;
}
function _fariFloatDiv(a, b, nanPol, infPol) {
  const fa = _fariFloatGuard(a, nanPol, infPol);
  const fb = _fariFloatGuard(b, nanPol, infPol);
  if (fb === 0) {
    if (infPol === "reject" || (fa === 0 && nanPol === "reject")) {
      _fariFail("F5-DIV-ZERO", "Float64 division by zero rejected under policy");
    }
  }
  return _fariFloatGuard(fa / fb, nanPol, infPol);
}
function _fariFloatRel(op, a, b, nanPol) {
  if (typeof a !== "number" || typeof b !== "number") _fariFail("F5-TYPE", "expected float64");
  const aNaN = Number.isNaN(a), bNaN = Number.isNaN(b);
  if (aNaN || bNaN) {
    if (nanPol === "allow") return op === "!=";
    if (nanPol === "reject") _fariFail("F5-FLOAT", "NaN rejected in comparison under NaN=reject policy");
    const c = (aNaN && bNaN) ? 0 : (aNaN ? 1 : -1);
    return op === "==" ? c === 0 : op === "!=" ? c !== 0 : op === "<" ? c < 0 : op === "<=" ? c <= 0 : op === ">" ? c > 0 : c >= 0;
  }
  return op === "==" ? a === b : op === "!=" ? a !== b : op === "<" ? a < b : op === "<=" ? a <= b : op === ">" ? a > b : a >= b;
}

// --- Fixed-point exact decimal arithmetic ---
function _fariPow10(n) {
  let r = 1n;
  for (let i = 0; i < n; i++) r *= 10n;
  return r;
}
function _fariDivRound(num, den, rounding, pol) {
  if (den === 0n) _fariFail("F5-DIV-ZERO", "fixed division by zero");
  const neg = (num < 0n) !== (den < 0n);
  const anum = num < 0n ? -num : num;
  const aden = den < 0n ? -den : den;
  let q = anum / aden;
  const rem = anum % aden;
  if (rem === 0n) return neg ? -q : q;
  if (pol === "exact") {
    _fariFail("F5-ARITH-OVERFLOW", "inexact fixed/cast arithmetic under exact policy");
  }
  const twice = rem * 2n;
  let inc = false;
  if (rounding === "half_up") {
    inc = twice >= aden;
  } else if (rounding === "half_even") {
    inc = twice > aden || (twice === aden && (q & 1n) === 1n);
  } else if (rounding === "floor") {
    inc = neg;
  } else if (rounding === "ceil") {
    inc = !neg;
  }
  if (inc) q += 1n;
  return neg ? -q : q;
}
function _fariFixedMake(val, scale, precision, pol) {
  let minB = -9223372036854775808n;
  let maxB = 9223372036854775807n;
  if (precision > 0) {
    const pb = _fariPow10(precision) - 1n;
    if (-pb > minB) minB = -pb;
    if (pb < maxB) maxB = pb;
  }
  if (val < minB || val > maxB) {
    if (pol === "saturating") {
      val = val < minB ? minB : maxB;
    } else {
      _fariFail("F5-ARITH-OVERFLOW", "Fixed precision overflow");
    }
  }
  return _fariBrand("fixed", { kind: "fixed", value: val, scale, precision });
}
function _fariFixedToDecimal(f) {
  const neg = f.value < 0n;
  const av = (neg ? -f.value : f.value).toString();
  if (f.scale === 0) return (neg ? "-" : "") + av;
  const pad = av.padStart(f.scale + 1, "0");
  const split = pad.length - f.scale;
  return (neg ? "-" : "") + pad.slice(0, split) + "." + pad.slice(split);
}
function _fariFixedFromDecimalStr(lex, scale, precision, rounding, pol) {
  const m = /^(-?)([0-9]+)(?:\.([0-9]+))?(?:[eE]([+-]?[0-9]+))?$/.exec(String(lex).trim());
  if (!m) _fariFail("F5-JSON", "invalid decimal number: " + lex);
  const neg = m[1] === "-";
  const digits = m[2] + (m[3] || "");
  let exp10 = -(m[3] ? m[3].length : 0) + (m[4] ? parseInt(m[4], 10) : 0) + scale;
  let num = BigInt(digits);
  if (neg) num = -num;
  let den = 1n;
  if (exp10 >= 0) {
    num *= _fariPow10(exp10);
  } else {
    den = _fariPow10(-exp10);
  }
  const q = _fariDivRound(num, den, rounding || "half_even", pol || "checked");
  return _fariFixedMake(q, scale, precision, pol || "checked");
}
const _FARI_F64_BUF = new ArrayBuffer(8);
const _FARI_F64_VIEW = new DataView(_FARI_F64_BUF);
function _fariFloatToRat(x) {
  if (typeof x !== "number" || !Number.isFinite(x)) {
    _fariFail("F5-FLOAT", "non-finite Float64 cannot be cast cleanly");
  }
  if (x === 0) return [0n, 1n];
  _FARI_F64_VIEW.setFloat64(0, x, false);
  const bits = _FARI_F64_VIEW.getBigUint64(0, false);
  const neg = (bits >> 63n) !== 0n;
  const expBits = Number((bits >> 52n) & 0x7ffn);
  const fracBits = bits & 0xfffffffffffffn;
  let mant, exp;
  if (expBits === 0) {
    mant = fracBits;
    exp = -1074;
  } else {
    mant = (1n << 52n) | fracBits;
    exp = expBits - 1075;
  }
  let num = neg ? -mant : mant;
  let den = 1n;
  if (exp >= 0) num <<= BigInt(exp);
  else den <<= BigInt(-exp);
  return [num, den];
}
function _fariCastNumeric(val, srcKind, dstKind, scale, precision, rounding, pol, nanPol, infPol) {
  let num, den;
  if (srcKind === "Float64" || (typeof val === "number" && (srcKind === "" || !_FARI_INT_LIMITS[srcKind]))) {
    if (dstKind === "Float64") return _fariFloatGuard(val, nanPol || "reject", infPol || "reject");
    [num, den] = _fariFloatToRat(val);
  } else if (srcKind === "Fixed" || (val !== null && typeof val === "object" && _fariBrandOf(val) === "fixed")) {
    num = val.value;
    den = _fariPow10(val.scale);
  } else if (typeof val === "bigint") {
    num = val;
    den = 1n;
  } else if (typeof val === "number") {
    if (!Number.isFinite(val) || !Number.isInteger(val)) _fariFail("F5-TYPE", "expected integer value in cast");
    num = BigInt(val);
    den = 1n;
  } else {
    _fariFail("F5-TYPE", "cannot cast non-numeric value to " + dstKind);
  }
  const rm = rounding || "half_even";
  const policy = pol || "checked";
  if (_FARI_INT_LIMITS[dstKind]) {
    const q = _fariDivRound(num, den, rm, policy);
    return _fariFitInt(dstKind, q, policy);
  }
  if (dstKind === "Fixed") {
    const q = _fariDivRound(num * _fariPow10(scale), den, rm, policy);
    return _fariFixedMake(q, scale, precision, policy);
  }
  if (dstKind === "Float64") {
    let f;
    if (den === 1n) {
      f = Number(num);
    } else if (srcKind === "Fixed" || (val !== null && typeof val === "object" && _fariBrandOf(val) === "fixed")) {
      f = Number(_fariFixedToDecimal(val));
    } else {
      f = Number(num) / Number(den);
    }
    return _fariFloatGuard(f, nanPol || "reject", infPol || "reject");
  }
  _fariFail("F5-TYPE", "unsupported numeric cast target " + dstKind);
}
function _fariFixedAdd(a, b, rounding, pol) {
  return _fariFixedMake(a.value + b.value, a.scale, a.precision, pol);
}
function _fariFixedSub(a, b, rounding, pol) {
  return _fariFixedMake(a.value - b.value, a.scale, a.precision, pol);
}
function _fariFixedMul(a, b, rounding, pol) {
  const scaled = _fariDivRound(a.value * b.value, _fariPow10(a.scale), rounding, pol);
  return _fariFixedMake(scaled, a.scale, a.precision, pol);
}
function _fariFixedDiv(a, b, rounding, pol) {
  if (b.value === 0n) _fariFail("F5-DIV-ZERO", "Fixed division by zero");
  const scaled = _fariDivRound(a.value * _fariPow10(a.scale), b.value, rounding, pol);
  return _fariFixedMake(scaled, a.scale, a.precision, pol);
}
function _fariFixedMod(a, b, pol) {
  if (b.value === 0n) _fariFail("F5-DIV-ZERO", "Fixed modulo by zero");
  return _fariFixedMake(a.value % b.value, a.scale, a.precision, pol);
}
function _fariFixedNeg(a, pol) { return _fariFixedMake(-a.value, a.scale, a.precision, pol); }
function _fariFixedAbs(a, pol) { return _fariFixedMake(a.value < 0n ? -a.value : a.value, a.scale, a.precision, pol); }

// --- Option, Result, JsonPresence constructors ---
const _FARI_NONE = Object.freeze(_fariBrand("option", { tag: "none" }));
function _fariSome(v) { return _fariBrand("option", { tag: "some", value: v }); }
function _fariNone() { return _FARI_NONE; }
function _fariOk(v) { return _fariBrand("result", { ok: true, value: v }); }
function _fariErr(e) { return _fariBrand("result", { ok: false, error: e }); }
function _fariProp(res) {
  const b = _fariBrandOf(res);
  if (res && (b === "result" || b === undefined) && res.ok === true) return res.value;
  if (res && (b === "result" || b === undefined) && res.ok === false) throw new _FariPropagate(res.error);
  _fariFail("F5-TYPE", "propagate requires Result value");
}

// --- Explicit-unit Timestamp & Duration helpers ---
const _FARI_TIME_NS = { ns: 1n, us: 1000n, ms: 1000000n, s: 1000000000n };
function _fariScaleUnit(val, fromUnit, toUnit) {
  if (fromUnit === toUnit) return val;
  const f = _FARI_TIME_NS[fromUnit], t = _FARI_TIME_NS[toUnit];
  if (!f || !t) _fariFail("F5-UNIT", "invalid time unit");
  if (f >= t) {
    return _fariFitInt("Int64", val * (f / t), "checked");
  }
  return _fariFitInt("Int64", val / (t / f), "checked");
}
function _fariTimeMake(kind, value, unit) {
  return _fariBrand(kind, { kind, value: _fariFitInt("Int64", _fariAsBigInt("Int64", value), "checked"), unit });
}
function _fariTimeAdd(ts, dur) {
  const delta = _fariScaleUnit(dur.value, dur.unit, ts.unit);
  return _fariTimeMake("timestamp", ts.value + delta, ts.unit);
}
function _fariTimeSub(ts, dur) {
  if (dur && dur.kind === "timestamp") {
    return _fariTimeDiff(ts, dur, ts.unit);
  }
  const delta = _fariScaleUnit(dur.value, dur.unit, ts.unit);
  return _fariTimeMake("timestamp", ts.value - delta, ts.unit);
}
function _fariTimeDiff(a, b, outUnit) {
  const u = outUnit || a.unit;
  const va = _fariScaleUnit(a.value, a.unit, u);
  const vb = _fariScaleUnit(b.value, b.unit, u);
  return _fariTimeMake("duration", va - vb, u);
}
function _fariTimeCompare(a, b) {
  const na = _fariAsBigInt("Int64", a.value) * _FARI_TIME_NS[a.unit];
  const nb = _fariAsBigInt("Int64", b.value) * _FARI_TIME_NS[b.unit];
  return na < nb ? -1 : na > nb ? 1 : 0;
}
function _fariTimeUnixMillis(ts) {
  return _fariScaleUnit(ts.value, ts.unit, "ms");
}
function _fariTimeFromUnixMillis(ms, unit) {
  const v = _fariScaleUnit(_fariAsBigInt("Int64", ms), "ms", unit || "ms");
  return _fariTimeMake("timestamp", v, unit || "ms");
}
function _fariDurationAdd(a, b) {
  const vb = _fariScaleUnit(b.value, b.unit, a.unit);
  return _fariTimeMake("duration", a.value + vb, a.unit);
}
function _fariDurationSub(a, b) {
  const vb = _fariScaleUnit(b.value, b.unit, a.unit);
  return _fariTimeMake("duration", a.value - vb, a.unit);
}
function _fariDurationMul(d, k) {
  return _fariTimeMake("duration", d.value * _fariAsBigInt("Int64", k), d.unit);
}
function _fariDurationNeg(d, pol) {
  return _fariTimeMake("duration", _fariIntNeg("Int64", d.value, pol), d.unit);
}
function _fariDurationAbs(d, pol) {
  return _fariTimeMake("duration", _fariIntAbs("Int64", d.value, pol), d.unit);
}
function _fariDurationDiv(d, k) {
  if (k !== null && typeof k === "object" && k.kind === "duration") {
    if (k.value === 0n) _fariFail("F5-DIV-ZERO", "duration division by zero");
    const rhs = _fariScaleUnit(k.value, k.unit, d.unit);
    if (rhs === 0n) _fariFail("F5-DIV-ZERO", "duration division by zero");
    return _fariFitInt("Int64", d.value / rhs, "checked");
  }
  const bk = _fariAsBigInt("Int64", k);
  if (bk === 0n) _fariFail("F5-DIV-ZERO", "duration division by zero");
  return _fariTimeMake("duration", d.value / bk, d.unit);
}

// --- Canonical total order & structural equality ---
function _fariCmpStr(a, b) {
  if (a === b) return 0;
  let ia = 0, ib = 0;
  while (ia < a.length && ib < b.length) {
    const ca = a.codePointAt(ia), cb = b.codePointAt(ib);
    if (ca !== cb) return ca < cb ? -1 : 1;
    ia += ca > 0xffff ? 2 : 1;
    ib += cb > 0xffff ? 2 : 1;
  }
  return ia < a.length ? 1 : ib < b.length ? -1 : 0;
}
function _fariCmp(a, b) {
  if (a === b) return 0;
  if (a === null || a === undefined) return (b === null || b === undefined) ? 0 : -1;
  if (b === null || b === undefined) return 1;
  const ta = typeof a, tb = typeof b;
  if (ta === "boolean" && tb === "boolean") return a === b ? 0 : (a ? 1 : -1);
  if (ta === "number" && tb === "number") {
    if (Number.isNaN(a) && Number.isNaN(b)) return 0;
    if (Number.isNaN(a)) return 1;
    if (Number.isNaN(b)) return -1;
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (ta === "bigint" && tb === "bigint") return a < b ? -1 : a > b ? 1 : 0;
  if (ta === "string" && tb === "string") return _fariCmpStr(a, b);
  if (a instanceof Uint8Array && b instanceof Uint8Array) {
    const n = Math.min(a.length, b.length);
    for (let i = 0; i < n; i++) {
      if (a[i] !== b[i]) return a[i] < b[i] ? -1 : 1;
    }
    return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
  }
  if (Array.isArray(a) && Array.isArray(b)) {
    const n = Math.min(a.length, b.length);
    for (let i = 0; i < n; i++) {
      const c = _fariCmp(a[i], b[i]);
      if (c !== 0) return c;
    }
    return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
  }
  if (ta === "object" && tb === "object") {
    const ba = _fariBrandOf(a), bb = _fariBrandOf(b);
    if (ba === "fixed" && bb === "fixed") return a.value < b.value ? -1 : a.value > b.value ? 1 : 0;
    if ((ba === "timestamp" && bb === "timestamp") || (ba === "duration" && bb === "duration")) {
      return _fariTimeCompare(a, b);
    }
    if (ba === "ref" && bb === "ref") {
      const c = _fariCmpStr(a.arena, b.arena);
      return c !== 0 ? c : (a.index < b.index ? -1 : a.index > b.index ? 1 : 0);
    }
    if (ba === "option" && bb === "option") {
      if (a.tag === "none") return b.tag === "none" ? 0 : -1;
      if (b.tag === "none") return 1;
      return _fariCmp(a.value, b.value);
    }
    if (ba === "result" && bb === "result") {
      if (a.ok !== b.ok) return a.ok ? -1 : 1;
      return a.ok ? _fariCmp(a.value, b.value) : _fariCmp(a.error, b.error);
    }
    if (ba === "map" && bb === "map") return _fariCmp(a.entries, b.entries);
    if ((ba === "set" && bb === "set") || (ba === "queue" && bb === "queue") || (ba === "arena" && bb === "arena")) {
      return _fariCmp(a.items, b.items);
    }
    if (ba === "pqueue" && bb === "pqueue") {
      const n = Math.min(a.items.length, b.items.length);
      for (let i = 0; i < n; i++) {
        const c = _fariCmp([a.items[i].elem, a.items[i].prio], [b.items[i].elem, b.items[i].prio]);
        if (c !== 0) return c;
      }
      return a.items.length < b.items.length ? -1 : a.items.length > b.items.length ? 1 : 0;
    }
    if (ba === "presence" && bb === "presence") {
      const rank = { missing: 0, null: 1, value: 2 };
      if (rank[a.state] !== rank[b.state]) return rank[a.state] < rank[b.state] ? -1 : 1;
      return a.state === "value" ? _fariCmp(a.value, b.value) : 0;
    }
    if (ba === "json" && bb === "json") {
      if (a.kind !== b.kind) return _fariCmpStr(a.kind, b.kind);
      if (a.kind === "object") return _fariCmp(a.entries, b.entries);
      if (a.kind === "number") {
        const ra = typeof a.raw === "string" ? a.raw : String(a.value);
        const rb = typeof b.raw === "string" ? b.raw : String(b.value);
        if (/^-?[0-9]+$/.test(ra) && /^-?[0-9]+$/.test(rb)) {
          const ia = BigInt(ra), ib = BigInt(rb);
          return ia < ib ? -1 : ia > ib ? 1 : 0;
        }
        const c = _fariCmp(a.value, b.value);
        return c !== 0 ? c : _fariCmpStr(ra, rb);
      }
      return _fariCmp(a.value, b.value);
    }
    if (ba === "choice" && bb === "choice") {
      if (a.__tag !== b.__tag) return a.__tag < b.__tag ? -1 : 1;
      const ka = Object.keys(a).filter((k) => k !== "__tag" && k !== "tag").sort();
      const kb = Object.keys(b).filter((k) => k !== "__tag" && k !== "tag").sort();
      const nk = Math.min(ka.length, kb.length);
      for (let i = 0; i < nk; i++) {
        const kc = _fariCmpStr(ka[i], kb[i]);
        if (kc !== 0) return kc;
        const vc = _fariCmp(a[ka[i]], b[kb[i]]);
        if (vc !== 0) return vc;
      }
      return ka.length < kb.length ? -1 : ka.length > kb.length ? 1 : 0;
    }
    if (ba !== undefined && bb !== undefined && ba !== bb) {
      return _fariCmpStr(ba, bb);
    }
    const ka = Object.keys(a).sort();
    const kb = Object.keys(b).sort();
    const nk = Math.min(ka.length, kb.length);
    for (let i = 0; i < nk; i++) {
      const kc = _fariCmpStr(ka[i], kb[i]);
      if (kc !== 0) return kc;
      const vc = _fariCmp(a[ka[i]], b[kb[i]]);
      if (vc !== 0) return vc;
    }
    return ka.length < kb.length ? -1 : ka.length > kb.length ? 1 : 0;
  }
  return _fariCmpStr(String(a), String(b));
}
function _fariEq(a, b) {
  return _fariCmp(a, b) === 0;
}
function _fariCmpTyped(schema, a, b) {
  const s = schema ? _fariResolveSchema(schema) : null;
  if (!s) return _fariCmp(a, b);
  switch (s.kind) {
    case "Unit": case "Never":
      return 0;
    case "Bool": case "Int8": case "Int16": case "Int32": case "Int64":
    case "UInt8": case "UInt16": case "UInt32": case "UInt64":
    case "Float64": case "Utf8": case "Bytes":
      return _fariCmp(a, b);
    case "Fixed": {
      const va = _fariAsBigInt("Int64", a.value), vb = _fariAsBigInt("Int64", b.value);
      return va < vb ? -1 : va > vb ? 1 : 0;
    }
    case "Timestamp": case "Duration":
      return _fariTimeCompare(a, b);
    case "Ref": {
      const c = _fariCmpStr(a.arena, b.arena);
      return c !== 0 ? c : (a.index < b.index ? -1 : a.index > b.index ? 1 : 0);
    }
    case "Option":
      if (a.tag === "none") return b.tag === "none" ? 0 : -1;
      if (b.tag === "none") return 1;
      return _fariCmpTyped(s.elem, a.value, b.value);
    case "Result":
      if (Boolean(a.ok) !== Boolean(b.ok)) return a.ok ? -1 : 1;
      return a.ok ? _fariCmpTyped(s.elem, a.value, b.value) : _fariCmpTyped(s.err, a.error, b.error);
    case "Tuple":
      for (let i = 0; i < s.elems.length; i++) {
        const c = _fariCmpTyped(s.elems[i], a[i], b[i]);
        if (c !== 0) return c;
      }
      return 0;
    case "Seq": {
      const n = Math.min(a.length, b.length);
      for (let i = 0; i < n; i++) {
        const c = _fariCmpTyped(s.elem, a[i], b[i]);
        if (c !== 0) return c;
      }
      return a.length < b.length ? -1 : a.length > b.length ? 1 : 0;
    }
    case "Map": {
      const n = Math.min(a.entries.length, b.entries.length);
      for (let i = 0; i < n; i++) {
        const kc = _fariCmpTyped(s.key, a.entries[i][0], b.entries[i][0]);
        if (kc !== 0) return kc;
        const vc = _fariCmpTyped(s.elem, a.entries[i][1], b.entries[i][1]);
        if (vc !== 0) return vc;
      }
      return a.entries.length < b.entries.length ? -1 : a.entries.length > b.entries.length ? 1 : 0;
    }
    case "Set": case "Queue": case "Arena": {
      const n = Math.min(a.items.length, b.items.length);
      for (let i = 0; i < n; i++) {
        const c = _fariCmpTyped(s.elem, a.items[i], b.items[i]);
        if (c !== 0) return c;
      }
      return a.items.length < b.items.length ? -1 : a.items.length > b.items.length ? 1 : 0;
    }
    case "PQueue": {
      const n = Math.min(a.items.length, b.items.length);
      for (let i = 0; i < n; i++) {
        let c = _fariCmpTyped(s.elem, a.items[i].elem, b.items[i].elem);
        if (c !== 0) return c;
        if (s.priority) {
          c = _fariCmpTyped(s.priority, a.items[i].prio, b.items[i].prio);
          if (c !== 0) return c;
        }
      }
      return a.items.length < b.items.length ? -1 : a.items.length > b.items.length ? 1 : 0;
    }
    case "Record": {
      const fs = s.fields.slice().sort((x, y) => _fariCmpStr(x.name, y.name));
      for (const f of fs) {
        const c = _fariCmpTyped(f.type, a[f.name], b[f.name]);
        if (c !== 0) return c;
      }
      return 0;
    }
    case "Choice": {
      const na = _fariChoiceVariant(a), nb = _fariChoiceVariant(b);
      const va = s.variants.find((v) => v.name === na);
      const vb = s.variants.find((v) => v.name === nb);
      const ta = va ? va.tag : (typeof a.__tag === "number" ? a.__tag : 0);
      const tb = vb ? vb.tag : (typeof b.__tag === "number" ? b.__tag : 0);
      if (ta !== tb) return ta < tb ? -1 : 1;
      if (va) {
        const fs = va.fields.slice().sort((x, y) => _fariCmpStr(x.name, y.name));
        for (const f of fs) {
          const c = _fariCmpTyped(f.type, a[f.name], b[f.name]);
          if (c !== 0) return c;
        }
      }
      return 0;
    }
    case "JsonPresence": {
      const rank = { missing: 0, null: 1, value: 2 };
      if (rank[a.state] !== rank[b.state]) return rank[a.state] < rank[b.state] ? -1 : 1;
      return a.state === "value" ? _fariCmpTyped(s.elem, a.value, b.value) : 0;
    }
    default:
      return _fariCmp(a, b);
  }
}
function _fariEqTyped(schema, a, b) {
  return _fariCmpTyped(schema, a, b) === 0;
}

// --- Immutable bounded collections (Seq, Map, Set, Queue, PQueue, Arena/Ref) ---
function _fariIdx(idx, kind) {
  if (typeof idx === "bigint") {
    if (idx < 0n || idx > BigInt(Number.MAX_SAFE_INTEGER)) return -1;
    return Number(idx);
  }
  if (typeof idx === "number") {
    if (!Number.isInteger(idx) || idx < 0) return -1;
    return idx;
  }
  _fariFail("F5-TYPE", "invalid index for " + kind);
}
function _fariSeqGet(seq, idx, mode, errVal) {
  const i = _fariIdx(idx, "seq_get");
  const ok = i >= 0 && i < seq.length;
  if (mode === "option") return ok ? _fariSome(seq[i]) : _fariNone();
  if (mode === "result") return ok ? _fariOk(seq[i]) : _fariErr(errVal);
  if (!ok) _fariFail("F5-BOUND", "seq_get index out of bounds: " + i);
  return seq[i];
}
// A broken bound is Err for a Result output and an F5-BOUND trap for a plain one.
function _fariOutOfBounds(mode, errVal, msg) {
  if (mode === "result") return _fariErr(errVal);
  _fariFail("F5-BOUND", msg);
}
function _fariBounded(out, len, outMin, outMax, mode, errVal, op) {
  if (len < outMin || (outMax > 0 && len > outMax)) {
    return _fariOutOfBounds(mode, errVal, op + " length " + len + " outside " + outMin + ".." + outMax);
  }
  return mode === "result" ? _fariOk(out) : out;
}
// Clamps slice indices to len; null means the range is inverted.
function _fariRange(sIdx, eIdx, len, op) {
  // _fariIdx reports a UInt64 above 2^53 as -1, but for a slice it only means "past the end".
  const clamp = (idx) => {
    const i = _fariIdx(idx, op);
    return idx > len ? len : i;
  };
  const lo = clamp(sIdx), hi = clamp(eIdx);
  return lo < 0 || hi < 0 || sIdx > eIdx ? null : [lo, hi];
}
function _fariInverted(sIdx, eIdx, mode, errVal, op) {
  return _fariOutOfBounds(mode, errVal, op + " inverted range [" + sIdx + ":" + eIdx + "]");
}
function _fariSeqSlice(seq, sIdx, eIdx, outMin, outMax, mode, errVal) {
  const r = _fariRange(sIdx, eIdx, seq.length, "seq_slice");
  if (r === null) return _fariInverted(sIdx, eIdx, mode, errVal, "seq_slice");
  return _fariBounded(seq.slice(r[0], r[1]), r[1] - r[0], outMin, outMax, mode, errVal, "seq_slice");
}
function _fariSeqAppend(seq, elem, outMin, outMax, mode, errVal) {
  return _fariBounded(seq.concat([elem]), seq.length + 1, outMin, outMax, mode, errVal, "seq_append");
}
function _fariSeqConcat(a, b, outMin, outMax, mode, errVal) {
  return _fariBounded(a.concat(b), a.length + b.length, outMin, outMax, mode, errVal, "seq_concat");
}
function _fariSeqReverse(seq) { return seq.slice().reverse(); }
function _fariSeqDistinct(seq, elemSchema) {
  const out = [];
  for (const item of seq) {
    let seen = false;
    for (const prev of out) {
      if (_fariEqTyped(elemSchema, prev, item)) { seen = true; break; }
    }
    if (!seen) out.push(item);
  }
  return out;
}
function _fariSeqSort(seq, order, cmpOrKey, kind, keyOrElemSchema) {
  const dec = seq.map((v, i) => ({ v, i, k: kind === "key" ? cmpOrKey(v) : v }));
  dec.sort((a, b) => {
    let c;
    if (kind === "cmp") {
      const r = cmpOrKey(a.v, b.v);
      c = typeof r === "boolean" ? (r ? -1 : (_fariEqTyped(keyOrElemSchema, a.v, b.v) ? 0 : 1)) : (typeof r === "bigint" ? (r < 0n ? -1 : r > 0n ? 1 : 0) : (r < 0 ? -1 : r > 0 ? 1 : 0));
    } else {
      c = _fariCmpTyped(keyOrElemSchema, a.k, b.k);
    }
    if (order === "desc" && kind !== "cmp") c = -c;
    return c !== 0 ? c : (a.i - b.i);
  });
  return dec.map((d) => d.v);
}
function _fariSeqMap(seq, fn) { return seq.map((v) => fn(v)); }
function _fariSeqFilter(seq, fn) { return seq.filter((v) => Boolean(fn(v))); }
function _fariSeqPartition(seq, fn) {
  const t = [], f = [];
  for (const v of seq) {
    if (fn(v)) t.push(v); else f.push(v);
  }
  return [t, f];
}
function _fariSeqZip(a, b, outMax, mode, errVal) {
  const n = Math.min(a.length, b.length);
  if (outMax > 0 && n > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "seq_zip exceeds max capacity " + outMax);
  }
  const out = [];
  for (let i = 0; i < n; i++) out.push([a[i], b[i]]);
  return mode === "result" ? _fariOk(out) : out;
}

// Deterministic Map (sorted by _fariCmpTyped)
const _FARI_SCHEMA = Symbol("fari.schema");
function _fariAttachSchema(obj, sch) {
  if (sch) Object.defineProperty(obj, _FARI_SCHEMA, { value: sch });
  return obj;
}
function _fariMapNew(max, keySchema) { return _fariAttachSchema(_fariBrand("map", { kind: "map", max, entries: [] }), keySchema); }
function _fariMapSearch(entries, k, keySchema) {
  let lo = 0, hi = entries.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    const c = _fariCmpTyped(keySchema, entries[mid][0], k);
    if (c === 0) return [true, mid];
    if (c < 0) lo = mid + 1; else hi = mid - 1;
  }
  return [false, lo];
}
function _fariMapGet(m, k, keySchema) {
  const [found, idx] = _fariMapSearch(m.entries, k, keySchema || m[_FARI_SCHEMA]);
  return found ? _fariSome(m.entries[idx][1]) : _fariNone();
}
function _fariMapHas(m, k, keySchema) { return _fariMapSearch(m.entries, k, keySchema || m[_FARI_SCHEMA])[0]; }
function _fariMapPut(m, k, v, outMax, mode, errVal, keySchema) {
  const cap = outMax > 0 ? outMax : m.max;
  const ks = keySchema || m[_FARI_SCHEMA];
  const [found, idx] = _fariMapSearch(m.entries, k, ks);
  if (!found && cap > 0 && m.entries.length + 1 > cap) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "map_put exceeds max capacity " + cap);
  }
  const next = m.entries.slice();
  if (found) next[idx] = [k, v]; else next.splice(idx, 0, [k, v]);
  const res = _fariAttachSchema(_fariBrand("map", { kind: "map", max: cap, entries: next }), ks);
  return mode === "result" ? _fariOk(res) : res;
}
function _fariMapDelete(m, k, keySchema) {
  const ks = keySchema || m[_FARI_SCHEMA];
  const [found, idx] = _fariMapSearch(m.entries, k, ks);
  if (!found) return m;
  const next = m.entries.slice();
  next.splice(idx, 1);
  return _fariAttachSchema(_fariBrand("map", { kind: "map", max: m.max, entries: next }), ks);
}
function _fariMapKeys(m) { return m.entries.map((e) => e[0]); }
function _fariMapEntries(m) { return m.entries.map((e) => [e[0], e[1]]); }
function _fariMapLen(m) { return BigInt(m.entries.length); }

// Deterministic Set (sorted by _fariCmpTyped)
function _fariSetNew(max, elemSchema) { return _fariAttachSchema(_fariBrand("set", { kind: "set", max, items: [] }), elemSchema); }
function _fariSetSearch(items, v, elemSchema) {
  let lo = 0, hi = items.length - 1;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    const c = _fariCmpTyped(elemSchema, items[mid], v);
    if (c === 0) return [true, mid];
    if (c < 0) lo = mid + 1; else hi = mid - 1;
  }
  return [false, lo];
}
function _fariSetHas(s, v, elemSchema) { return _fariSetSearch(s.items, v, elemSchema || s[_FARI_SCHEMA])[0]; }
function _fariSetAdd(s, v, outMax, mode, errVal, elemSchema) {
  const cap = outMax > 0 ? outMax : s.max;
  const es = elemSchema || s[_FARI_SCHEMA];
  const [found, idx] = _fariSetSearch(s.items, v, es);
  if (!found && cap > 0 && s.items.length + 1 > cap) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "set_add exceeds max capacity " + cap);
  }
  if (found) {
    const res = _fariAttachSchema(_fariBrand("set", { kind: "set", max: cap, items: s.items.slice() }), es);
    return mode === "result" ? _fariOk(res) : res;
  }
  const next = s.items.slice();
  next.splice(idx, 0, v);
  const res = _fariAttachSchema(_fariBrand("set", { kind: "set", max: cap, items: next }), es);
  return mode === "result" ? _fariOk(res) : res;
}
function _fariSetRemove(s, v, elemSchema) {
  const es = elemSchema || s[_FARI_SCHEMA];
  const [found, idx] = _fariSetSearch(s.items, v, es);
  if (!found) return s;
  const next = s.items.slice();
  next.splice(idx, 1);
  return _fariAttachSchema(_fariBrand("set", { kind: "set", max: s.max, items: next }), es);
}
function _fariSetUnion(a, b, outMax, mode, errVal, elemSchema) {
  const cap = outMax > 0 ? outMax : Math.max(a.max, b.max);
  const es = elemSchema || a[_FARI_SCHEMA] || b[_FARI_SCHEMA];
  const next = [];
  let i = 0, j = 0;
  while (i < a.items.length || j < b.items.length) {
    if (j >= b.items.length) { next.push(a.items[i++]); }
    else if (i >= a.items.length) { next.push(b.items[j++]); }
    else {
      const c = _fariCmpTyped(es, a.items[i], b.items[j]);
      if (c < 0) next.push(a.items[i++]);
      else if (c > 0) next.push(b.items[j++]);
      else { next.push(a.items[i++]); j++; }
    }
    if (cap > 0 && next.length > cap) {
      if (mode === "result") return _fariErr(errVal);
      _fariFail("F5-BOUND", "set_union exceeds max capacity " + cap);
    }
  }
  const res = _fariAttachSchema(_fariBrand("set", { kind: "set", max: cap, items: next }), es);
  return mode === "result" ? _fariOk(res) : res;
}
function _fariSetIntersect(a, b, outMax, mode, errVal, elemSchema) {
  const cap = outMax > 0 ? outMax : Math.min(a.max, b.max);
  const es = elemSchema || a[_FARI_SCHEMA] || b[_FARI_SCHEMA];
  const next = [];
  let i = 0, j = 0;
  while (i < a.items.length && j < b.items.length) {
    const c = _fariCmpTyped(es, a.items[i], b.items[j]);
    if (c < 0) i++;
    else if (c > 0) j++;
    else { next.push(a.items[i++]); j++; }
  }
  const res = _fariAttachSchema(_fariBrand("set", { kind: "set", max: cap, items: next }), es);
  return _fariBounded(res, next.length, 0, cap, mode, errVal, "set_intersect");
}
function _fariSetDiff(a, b, outMax, mode, errVal, elemSchema) {
  const cap = outMax > 0 ? outMax : a.max;
  const es = elemSchema || a[_FARI_SCHEMA] || b[_FARI_SCHEMA];
  const next = [];
  let i = 0, j = 0;
  while (i < a.items.length) {
    if (j >= b.items.length) { next.push(a.items[i++]); continue; }
    const c = _fariCmpTyped(es, a.items[i], b.items[j]);
    if (c < 0) next.push(a.items[i++]);
    else if (c > 0) j++;
    else { i++; j++; }
  }
  const res = _fariAttachSchema(_fariBrand("set", { kind: "set", max: cap, items: next }), es);
  return _fariBounded(res, next.length, 0, cap, mode, errVal, "set_diff");
}
function _fariSetItems(s) { return s.items.slice(); }
function _fariSetLen(s) { return BigInt(s.items.length); }

// Deterministic FIFO Queue & Priority Queue
function _fariQueueNew(max) { return _fariBrand("queue", { kind: "queue", max, items: [] }); }
function _fariQueuePush(q, v, outMax, mode, errVal) {
  const cap = outMax > 0 ? outMax : q.max;
  if (cap > 0 && q.items.length + 1 > cap) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "queue_push exceeds max capacity " + cap);
  }
  const res = _fariBrand("queue", { kind: "queue", max: cap, items: q.items.concat([v]) });
  return mode === "result" ? _fariOk(res) : res;
}
function _fariQueuePop(q, shape) {
  if (q.items.length === 0) {
    if (shape === "option_pair" || shape === "option") return _fariNone();
    return [_fariNone(), q];
  }
  const elem = q.items[0];
  const rest = _fariBrand("queue", { kind: "queue", max: q.max, items: q.items.slice(1) });
  if (shape === "option_pair") return _fariSome([elem, rest]);
  if (shape === "option") return _fariSome(elem);
  return [_fariSome(elem), rest];
}
function _fariQueuePeek(q) { return q.items.length === 0 ? _fariNone() : _fariSome(q.items[0]); }
function _fariQueueLen(q) { return BigInt(q.items.length); }

function _fariPQueueNew(max, order, cmpSchema) { return _fariAttachSchema(_fariBrand("pqueue", { kind: "pqueue", max, order: order || "asc", nextSeq: 0, items: [] }), cmpSchema); }
function _fariPQueuePush(pq, elem, prio, hasPrio, outMax, mode, errVal, cmpSchema) {
  const cap = outMax > 0 ? outMax : pq.max;
  const cs = cmpSchema || pq[_FARI_SCHEMA];
  if (cap > 0 && pq.items.length + 1 > cap) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "pqueue_push exceeds max capacity " + cap);
  }
  const entry = { elem, prio, seq: pq.nextSeq };
  const next = pq.items.slice();
  let insertAt = next.length;
  for (let i = 0; i < next.length; i++) {
    let c = hasPrio ? _fariCmpTyped(cs, entry.prio, next[i].prio) : _fariCmpTyped(cs, entry.elem, next[i].elem);
    if (pq.order === "desc") c = -c;
    if (c < 0 || (c === 0 && entry.seq < next[i].seq)) { insertAt = i; break; }
  }
  next.splice(insertAt, 0, entry);
  const res = _fariAttachSchema(_fariBrand("pqueue", { kind: "pqueue", max: cap, order: pq.order, nextSeq: pq.nextSeq + 1, items: next }), cs);
  return mode === "result" ? _fariOk(res) : res;
}
function _fariPQueuePop(pq, withPrio, shape) {
  if (pq.items.length === 0) {
    if (shape === "option_pair" || shape === "option") return _fariNone();
    return [_fariNone(), pq];
  }
  const head = pq.items[0];
  const payload = withPrio ? [head.elem, head.prio] : head.elem;
  const rest = _fariAttachSchema(_fariBrand("pqueue", { kind: "pqueue", max: pq.max, order: pq.order, nextSeq: pq.nextSeq, items: pq.items.slice(1) }), pq[_FARI_SCHEMA]);
  if (shape === "option_pair") return _fariSome([payload, rest]);
  if (shape === "option") return _fariSome(payload);
  return [_fariSome(payload), rest];
}
function _fariPQueuePeek(pq, withPrio) {
  if (pq.items.length === 0) return _fariNone();
  const head = pq.items[0];
  return _fariSome(withPrio ? [head.elem, head.prio] : head.elem);
}
function _fariPQueueLen(pq) { return BigInt(pq.items.length); }

// Bounded Arena & Ref
function _fariArenaNew(name, max) { return _fariBrand("arena", { kind: "arena", name, max, items: [] }); }
function _fariArenaAlloc(ar, elem, shape, errVal) {
  if (ar.max > 0 && ar.items.length >= ar.max) {
    if (shape === "pair_result") return [ar, _fariErr(errVal)];
    return _fariErr(errVal);
  }
  const ref = _fariBrand("ref", { kind: "ref", arena: ar.name, index: ar.items.length });
  const next = _fariBrand("arena", { kind: "arena", name: ar.name, max: ar.max, items: ar.items.concat([elem]) });
  if (shape === "pair_result") return [next, _fariOk(ref)];
  if (shape === "result_pair") return _fariOk([next, ref]);
  return _fariOk(ref);
}
function _fariArenaGet(ar, ref) {
  if (!ref || ref.kind !== "ref" || ref.arena !== ar.name || ref.index < 0 || ref.index >= ar.items.length) {
    return _fariNone();
  }
  return _fariSome(ar.items[ref.index]);
}
function _fariArenaSet(ar, ref, elem, isResult, errVal) {
  const valid = ref && ref.kind === "ref" && ref.arena === ar.name && ref.index >= 0 && ref.index < ar.items.length;
  if (!valid) {
    if (isResult) return _fariErr(errVal);
    _fariFail("F5-BOUND", "arena_set invalid ref");
  }
  const items = ar.items.slice();
  items[ref.index] = elem;
  const next = _fariBrand("arena", { kind: "arena", name: ar.name, max: ar.max, items });
  return isResult ? _fariOk(next) : next;
}
function _fariArenaLen(ar) { return BigInt(ar.items.length); }

// --- String & Bytes operations ---
function _fariStrByteLen(s) { return BigInt(_fariUtf8Encode(s).length); }
function _fariStrScalarLen(s) { return BigInt(_fariScalars(s).length); }
function _fariStrByteAt(s, idx, mode, errVal) {
  const b = _fariUtf8Encode(s);
  const i = _fariIdx(idx, "byte_at");
  const ok = i >= 0 && i < b.length;
  if (mode === "option") return ok ? _fariSome(b[i]) : _fariNone();
  if (mode === "result") return ok ? _fariOk(b[i]) : _fariErr(errVal);
  if (!ok) _fariFail("F5-BOUND", "byte_at out of bounds: " + i);
  return b[i];
}
function _fariStrScalarAt(s, idx, mode, errVal) {
  const sc = _fariScalars(s);
  const i = _fariIdx(idx, "scalar_at");
  const ok = i >= 0 && i < sc.length;
  if (mode === "option") return ok ? _fariSome(sc[i]) : _fariNone();
  if (mode === "result") return ok ? _fariOk(sc[i]) : _fariErr(errVal);
  if (!ok) _fariFail("F5-BOUND", "scalar_at out of bounds: " + i);
  return sc[i];
}
function _fariStrByteSlice(s, sIdx, eIdx, outMin, outMax, mode, errVal) {
  const b = _fariUtf8Encode(s);
  const r = _fariRange(sIdx, eIdx, b.length, "byte_slice");
  if (r === null) return _fariInverted(sIdx, eIdx, mode, errVal, "byte_slice");
  const dec = _fariUtf8DecodeStrict(b.slice(r[0], r[1]));
  if (dec === null) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-UTF8", "byte_slice does not fall on valid UTF-8 boundary");
  }
  return _fariBounded(dec, r[1] - r[0], outMin, outMax, mode, errVal, "byte_slice");
}
function _fariStrScalarSlice(s, sIdx, eIdx, outMin, outMax, mode, errVal) {
  const sc = _fariScalars(s);
  const r = _fariRange(sIdx, eIdx, sc.length, "scalar_slice");
  if (r === null) return _fariInverted(sIdx, eIdx, mode, errVal, "scalar_slice");
  const sub = String.fromCodePoint(...sc.slice(r[0], r[1]));
  return _fariBounded(sub, _fariUtf8Encode(sub).length, outMin, outMax, mode, errVal, "scalar_slice");
}
function _fariIsTrimSpace(c) {
  return (c >= 0x09 && c <= 0x0d) || c === 0x20 || c === 0x85 || c === 0xa0 ||
    c === 0x1680 || (c >= 0x2000 && c <= 0x200a) || c === 0x2028 || c === 0x2029 ||
    c === 0x202f || c === 0x205f || c === 0x3000;
}
function _fariStrTrim(s, outMax, mode, errVal) {
  _fariUtf8Encode(s);
  let lo = 0, hi = s.length;
  while (lo < hi && _fariIsTrimSpace(s.charCodeAt(lo))) lo++;
  while (hi > lo && _fariIsTrimSpace(s.charCodeAt(hi - 1))) hi--;
  const res = s.slice(lo, hi);
  if (outMax > 0 && _fariUtf8Encode(res).length > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "str_trim exceeds max bytes " + outMax);
  }
  return mode === "result" ? _fariOk(res) : res;
}
function _fariStrSplit(s, sep, maxSeq, maxElemBytes, mode, errVal) {
  const parts = sep === "" ? _fariScalars(s).map((cp) => String.fromCodePoint(cp)) : s.split(sep);
  if (maxSeq > 0 && parts.length > maxSeq) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "str_split exceeds max elements");
  }
  if (maxElemBytes > 0) {
    for (const p of parts) {
      if (_fariUtf8Encode(p).length > maxElemBytes) {
        if (mode === "result") return _fariErr(errVal);
        _fariFail("F5-BOUND", "str_split element exceeds max bytes");
      }
    }
  }
  return mode === "result" ? _fariOk(parts) : parts;
}
function _fariStrJoin(seq, sep, outMin, outMax, mode, errVal) {
  const joined = seq.join(sep);
  return _fariBounded(joined, _fariUtf8Encode(joined).length, outMin, outMax, mode, errVal, "str_join");
}
function _fariStrConcat(a, b, outMin, outMax, mode, errVal) {
  const cat = a + b;
  return _fariBounded(cat, _fariUtf8Encode(cat).length, outMin, outMax, mode, errVal, "str_concat");
}
function _fariStrFromBytes(bytes, outMin, outMax, errVal) {
  const s = _fariUtf8DecodeStrict(bytes);
  if (s === null) return _fariErr(errVal);
  return _fariBounded(s, bytes.length, outMin, outMax, "result", errVal, "str_from_bytes");
}
function _fariBytesAt(b, idx, mode, errVal) {
  const i = _fariIdx(idx, "bytes_at");
  const ok = i >= 0 && i < b.length;
  if (mode === "option") return ok ? _fariSome(b[i]) : _fariNone();
  if (mode === "result") return ok ? _fariOk(b[i]) : _fariErr(errVal);
  if (!ok) _fariFail("F5-BOUND", "bytes_at out of bounds: " + i);
  return b[i];
}
function _fariBytesSlice(b, sIdx, eIdx, outMin, outMax, mode, errVal) {
  const r = _fariRange(sIdx, eIdx, b.length, "bytes_slice");
  if (r === null) return _fariInverted(sIdx, eIdx, mode, errVal, "bytes_slice");
  return _fariBounded(b.slice(r[0], r[1]), r[1] - r[0], outMin, outMax, mode, errVal, "bytes_slice");
}
function _fariBytesConcat(a, b, outMin, outMax, mode, errVal) {
  const out = new Uint8Array(a.length + b.length);
  out.set(a, 0);
  out.set(b, a.length);
  return _fariBounded(out, out.length, outMin, outMax, mode, errVal, "bytes_concat");
}
function _fariBytesHexEncode(b, outMin, outMax, mode, errVal) {
  let hex = "";
  for (let i = 0; i < b.length; i++) hex += b[i].toString(16).padStart(2, "0");
  return _fariBounded(hex, hex.length, outMin, outMax, mode, errVal, "bytes_hex_encode");
}
function _fariBytesHexDecode(s, outMin, outMax, errVal) {
  if (typeof s !== "string" || s.length % 2 !== 0) return _fariErr(errVal);
  const out = new Uint8Array(s.length / 2);
  for (let i = 0; i < out.length; i++) {
    const chunk = s.slice(i * 2, i * 2 + 2);
    if (!/^[0-9a-fA-F]{2}$/.test(chunk)) return _fariErr(errVal);
    out[i] = parseInt(chunk, 16);
  }
  return _fariBounded(out, out.length, outMin, outMax, "result", errVal, "bytes_hex_decode");
}

// --- Bounded Regex helpers ---
function _fariCheckRegexInput(s, maxInput, maxSteps, mode, errVal) {
  const bl = _fariUtf8Encode(s).length;
  if (maxInput > 0 && bl > maxInput) {
    if (mode === "result") return false;
    _fariFail("F5-BOUND", "regex input exceeds max_input_bytes " + maxInput);
  }
  if (maxSteps > 0 && (bl + 1) > maxSteps) {
    if (mode === "result") return false;
    _fariFail("F5-BOUND", "regex steps exceed max_steps " + maxSteps);
  }
  return true;
}
function _fariRegexMatch(pat, s, maxInput, maxSteps) {
  _fariCheckRegexInput(s, maxInput, maxSteps, "plain", null);
  return new RegExp(pat, "u").test(s);
}
function _fariRegexFind(pat, s, maxInput, maxSteps, outMax, mode, errVal) {
  if (!_fariCheckRegexInput(s, maxInput, maxSteps, mode, errVal)) return _fariErr(errVal);
  const m = new RegExp(pat, "u").exec(s);
  if (!m) return mode === "result" ? _fariOk(_fariNone()) : _fariNone();
  if (outMax > 0 && _fariUtf8Encode(m[0]).length > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "regex_find match exceeds max bytes " + outMax);
  }
  const opt = _fariSome(m[0]);
  return mode === "result" ? _fariOk(opt) : opt;
}
function _fariRegexCapture(pat, s, maxInput, maxSteps, seqMax, elemMax, wantOption, elemIsOpt, mode, errVal) {
  if (!_fariCheckRegexInput(s, maxInput, maxSteps, mode, errVal)) return _fariErr(errVal);
  const m = new RegExp(pat, "u").exec(s);
  if (!m) {
    const empty = wantOption ? _fariNone() : [];
    return mode === "result" ? _fariOk(empty) : empty;
  }
  const rawGroups = Array.from(m);
  if (seqMax > 0 && rawGroups.length > seqMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "regex_capture groups exceed Seq max " + seqMax);
  }
  const groups = [];
  for (const g of rawGroups) {
    if (g === undefined) {
      groups.push(elemIsOpt ? _fariNone() : "");
      continue;
    }
    if (elemMax > 0 && _fariUtf8Encode(g).length > elemMax) {
      if (mode === "result") return _fariErr(errVal);
      _fariFail("F5-BOUND", "regex_capture group exceeds Utf8 max " + elemMax);
    }
    groups.push(elemIsOpt ? _fariSome(g) : g);
  }
  const out = wantOption ? _fariSome(groups) : groups;
  return mode === "result" ? _fariOk(out) : out;
}
function _fariRegexReplace(pat, s, repl, maxInput, maxSteps, outMax, mode, errVal) {
  if (!_fariCheckRegexInput(s, maxInput, maxSteps, mode, errVal)) return _fariErr(errVal);
  _fariUtf8Encode(repl);
  const isNameChar = /[\p{L}\p{N}_]/u;
  const res = s.replace(new RegExp(pat, "gu"), (...args) => {
    const whole = args[0];
    const groups = args.slice(1, args.length - 2);
    let named = null;
    if (args.length > 3 && typeof args[args.length - 1] === "object" && args[args.length - 1] !== null) {
      named = args[args.length - 1];
      groups.pop();
    }
    const resolveGroup = (name) => {
      if (named && Object.prototype.hasOwnProperty.call(named, name)) {
        return named[name] || "";
      }
      if (/^[0-9]+$/.test(name)) {
        const idx = parseInt(name, 10);
        return idx === 0 ? whole : (groups[idx - 1] || "");
      }
      return "";
    };
    let out = "";
    for (let i = 0; i < repl.length; i++) {
      if (repl[i] !== "$" || i + 1 >= repl.length) {
        out += repl[i];
        continue;
      }
      const nx = repl[i + 1];
      if (nx === "$") { out += "$"; i++; continue; }
      if (nx === "{") {
        const end = repl.indexOf("}", i + 2);
        if (end > i + 2) {
          out += resolveGroup(repl.slice(i + 2, end));
          i = end;
          continue;
        }
        out += "$";
        continue;
      }
      let j = i + 1;
      while (j < repl.length) {
        const cp = repl.codePointAt(j);
        const ch = String.fromCodePoint(cp);
        if (!isNameChar.test(ch)) break;
        j += cp > 0xffff ? 2 : 1;
      }
      if (j > i + 1) {
        out += resolveGroup(repl.slice(i + 1, j));
        i = j - 1;
        continue;
      }
      out += "$";
    }
    return out;
  });
  if (outMax > 0 && _fariUtf8Encode(res).length > outMax) {
    if (mode === "result") return _fariErr(errVal);
    _fariFail("F5-BOUND", "regex_replace exceeds max bytes " + outMax);
  }
  return mode === "result" ? _fariOk(res) : res;
}

// --- Strict RFC-8259 JSONValue parser, codec & recursive boundary validator ---
const _FARI_JSON_MISSING = Object.freeze(_fariBrand("json", { kind: "missing" }));
const _FARI_JSON_NULL = Object.freeze(_fariBrand("json", { kind: "null" }));

function _fariJsonLitNum(val) {
  if (typeof val === "bigint") {
    return _fariBrand("json", { kind: "number", value: Number(val), raw: val.toString() });
  }
  if (typeof val === "string") {
    if (!/^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$/.test(val)) {
      _fariFail("F5-JSON", "invalid JSON number literal: " + val);
    }
    return _fariBrand("json", { kind: "number", value: Number(val), raw: val });
  }
  if (val !== null && typeof val === "object" && _fariBrandOf(val) === "fixed") {
    const raw = _fariFixedToDecimal(val);
    return _fariBrand("json", { kind: "number", value: Number(raw), raw });
  }
  if (typeof val === "number") {
    if (!Number.isFinite(val)) _fariFail("F5-JSON", "non-finite Float64 cannot be represented in JSON");
    const n = Object.is(val, -0) ? 0 : val;
    return _fariBrand("json", { kind: "number", value: n, raw: String(n) });
  }
  _fariFail("F5-TYPE", "invalid JSON number value");
}

function _fariJsonLit(kind, val) {
  if (kind === "missing") return _FARI_JSON_MISSING;
  if (kind === "null") return _FARI_JSON_NULL;
  if (kind === "number") return _fariJsonLitNum(val);
  if (kind === "object") {
    const sorted = val.slice().sort((a, b) => _fariCmpStr(a[0], b[0]));
    return _fariBrand("json", { kind: "object", entries: sorted });
  }
  return _fariBrand("json", { kind, value: val });
}

function _fariJsonPresenceVal(val) {
  return _fariBrand("presence", { state: "value", value: val });
}
function _fariJsonPresenceNum(val) {
  if (typeof val === "number" && !Number.isFinite(val)) {
    _fariFail("F5-JSON", "non-finite Float64 cannot be represented in JSON");
  }
  return _fariJsonPresenceVal(val);
}
function _fariJsonPresenceStr(val) {
  _fariUtf8Encode(val);
  return _fariJsonPresenceVal(val);
}
function _fariPlainToJsonAst(node) {
  if (node === null || node === undefined) return _FARI_JSON_NULL;
  if (typeof node === "boolean") return _fariBrand("json", { kind: "bool", value: node });
  if (typeof node === "number") return _fariJsonLitNum(node);
  if (typeof node === "string") {
    _fariUtf8Encode(node);
    return _fariBrand("json", { kind: "string", value: node });
  }
  if (Array.isArray(node)) {
    return _fariBrand("json", { kind: "array", value: node.map(_fariPlainToJsonAst) });
  }
  if (typeof node === "object") {
    if (typeof node.__fariRawNum === "string") return _fariJsonLitNum(node.__fariRawNum);
    const keys = Object.keys(node).sort(_fariCmpStr);
    const entries = [];
    for (const k of keys) {
      const v = node[k];
      if (v === undefined) continue;
      _fariUtf8Encode(k);
      entries.push([k, _fariPlainToJsonAst(v)]);
    }
    return _fariBrand("json", { kind: "object", entries });
  }
  _fariFail("F5-JSON", "unsupported JSON value");
}
function _fariToJsonVal(val, schema) {
  if (_fariBrandOf(val) === "json") {
    if (val.kind === "missing") return _FARI_JSON_NULL;
    return val;
  }
  return _fariPlainToJsonAst(_fariToJsonPlain(val, schema));
}

function _fariParseJsonAst(txt, maxDepth, maxNodes) {
  if (typeof txt !== "string") throw "expected JSON string";
  _fariUtf8Encode(txt);
  let i = 0;
  const n = txt.length;
  let nodes = 0;

  function bumpNode(depth) {
    nodes++;
    if (maxDepth > 0 && depth > maxDepth) throw "json max depth exceeded";
    if (maxNodes > 0 && nodes > maxNodes) throw "json max nodes exceeded";
  }

  function skipWs() {
    while (i < n) {
      const c = txt.charCodeAt(i);
      if (c === 0x20 || c === 0x09 || c === 0x0a || c === 0x0d) {
        i++;
      } else {
        break;
      }
    }
  }

  function hexVal(ch) {
    if (ch >= 0x30 && ch <= 0x39) return ch - 0x30;
    if (ch >= 0x41 && ch <= 0x46) return ch - 0x41 + 10;
    if (ch >= 0x61 && ch <= 0x66) return ch - 0x61 + 10;
    return -1;
  }

  function readHex4() {
    if (i + 4 > n) throw "incomplete unicode escape";
    let v = 0;
    for (let k = 0; k < 4; k++) {
      const d = hexVal(txt.charCodeAt(i + k));
      if (d < 0) throw "invalid unicode escape";
      v = (v << 4) | d;
    }
    i += 4;
    return v;
  }

  function parseStr() {
    if (txt.charCodeAt(i) !== 0x22) throw "expected JSON string";
    i++;
    let out = "";
    while (i < n) {
      const c = txt.charCodeAt(i);
      if (c === 0x22) {
        i++;
        return out;
      }
      if (c < 0x20) throw "unescaped control character in JSON string";
      if (c === 0x5c) {
        i++;
        if (i >= n) throw "unterminated JSON escape";
        const esc = txt.charCodeAt(i++);
        switch (esc) {
          case 0x22: out += '"'; break;
          case 0x5c: out += '\\'; break;
          case 0x2f: out += '/'; break;
          case 0x62: out += '\b'; break;
          case 0x66: out += '\f'; break;
          case 0x6e: out += '\n'; break;
          case 0x72: out += '\r'; break;
          case 0x74: out += '\t'; break;
          case 0x75: {
            const cp = readHex4();
            if (cp >= 0xd800 && cp <= 0xdbff) {
              if (i + 2 > n || txt.charCodeAt(i) !== 0x5c || txt.charCodeAt(i + 1) !== 0x75) {
                throw "unpaired high surrogate in JSON string";
              }
              i += 2;
              const lo = readHex4();
              if (lo < 0xdc00 || lo > 0xdfff) throw "invalid low surrogate in JSON string";
              out += String.fromCodePoint(0x10000 + ((cp - 0xd800) << 10) + (lo - 0xdc00));
            } else if (cp >= 0xdc00 && cp <= 0xdfff) {
              throw "unpaired low surrogate in JSON string";
            } else {
              out += String.fromCharCode(cp);
            }
            break;
          }
          default:
            throw "invalid JSON escape";
        }
      } else if (c >= 0xd800 && c <= 0xdbff) {
        if (i + 1 >= n) throw "unpaired high surrogate";
        const lo = txt.charCodeAt(i + 1);
        if (lo < 0xdc00 || lo > 0xdfff) throw "invalid surrogate pair";
        out += txt.slice(i, i + 2);
        i += 2;
      } else if (c >= 0xdc00 && c <= 0xdfff) {
        throw "unpaired low surrogate";
      } else {
        out += txt[i++];
      }
    }
    throw "unterminated JSON string";
  }

  function parseNum() {
    const start = i;
    if (txt.charCodeAt(i) === 0x2d) i++;
    if (i >= n) throw "invalid JSON number";
    if (txt.charCodeAt(i) === 0x30) {
      i++;
      if (i < n && txt.charCodeAt(i) >= 0x30 && txt.charCodeAt(i) <= 0x39) {
        throw "leading zero in JSON number";
      }
    } else if (txt.charCodeAt(i) >= 0x31 && txt.charCodeAt(i) <= 0x39) {
      i++;
      while (i < n && txt.charCodeAt(i) >= 0x30 && txt.charCodeAt(i) <= 0x39) i++;
    } else {
      throw "invalid JSON number";
    }
    if (i < n && txt.charCodeAt(i) === 0x2e) {
      i++;
      if (i >= n || txt.charCodeAt(i) < 0x30 || txt.charCodeAt(i) > 0x39) throw "invalid fraction in JSON number";
      while (i < n && txt.charCodeAt(i) >= 0x30 && txt.charCodeAt(i) <= 0x39) i++;
    }
    if (i < n && (txt.charCodeAt(i) === 0x65 || txt.charCodeAt(i) === 0x45)) {
      i++;
      if (i < n && (txt.charCodeAt(i) === 0x2b || txt.charCodeAt(i) === 0x2d)) i++;
      if (i >= n || txt.charCodeAt(i) < 0x30 || txt.charCodeAt(i) > 0x39) throw "invalid exponent in JSON number";
      while (i < n && txt.charCodeAt(i) >= 0x30 && txt.charCodeAt(i) <= 0x39) i++;
    }
    const raw = txt.slice(start, i);
    return _fariBrand("json", { kind: "number", value: Number(raw), raw });
  }

  function parseVal(depth) {
    skipWs();
    if (i >= n) throw "unexpected end of JSON";
    const c = txt.charCodeAt(i);
    if (c === 0x6e && txt.startsWith("null", i)) {
      bumpNode(depth);
      i += 4;
      return _FARI_JSON_NULL;
    }
    if (c === 0x74 && txt.startsWith("true", i)) {
      bumpNode(depth);
      i += 4;
      return _fariBrand("json", { kind: "bool", value: true });
    }
    if (c === 0x66 && txt.startsWith("false", i)) {
      bumpNode(depth);
      i += 5;
      return _fariBrand("json", { kind: "bool", value: false });
    }
    if (c === 0x22) {
      bumpNode(depth);
      return _fariBrand("json", { kind: "string", value: parseStr() });
    }
    if (c === 0x2d || (c >= 0x30 && c <= 0x39)) {
      bumpNode(depth);
      return parseNum();
    }
    if (c === 0x5b) {
      bumpNode(depth);
      i++;
      skipWs();
      const arr = [];
      if (i < n && txt.charCodeAt(i) === 0x5d) {
        i++;
        return _fariBrand("json", { kind: "array", value: arr });
      }
      while (true) {
        arr.push(parseVal(depth + 1));
        skipWs();
        if (i >= n) throw "unclosed JSON array";
        const sep = txt.charCodeAt(i);
        if (sep === 0x2c) {
          i++;
          continue;
        }
        if (sep === 0x5d) {
          i++;
          return _fariBrand("json", { kind: "array", value: arr });
        }
        throw "expected ',' or ']' in JSON array";
      }
    }
    if (c === 0x7b) {
      bumpNode(depth);
      i++;
      skipWs();
      const entries = [];
      const seen = new Set();
      if (i < n && txt.charCodeAt(i) === 0x7d) {
        i++;
        return _fariBrand("json", { kind: "object", entries });
      }
      while (true) {
        skipWs();
        if (i >= n || txt.charCodeAt(i) !== 0x22) throw "expected JSON object key";
        const key = parseStr();
        if (seen.has(key)) throw "duplicate JSON object key: " + key;
        seen.add(key);
        skipWs();
        if (i >= n || txt.charCodeAt(i) !== 0x3a) throw "expected ':' after JSON object key";
        i++;
        const v = parseVal(depth + 1);
        entries.push([key, v]);
        skipWs();
        if (i >= n) throw "unclosed JSON object";
        const sep = txt.charCodeAt(i);
        if (sep === 0x2c) {
          i++;
          continue;
        }
        if (sep === 0x7d) {
          i++;
          entries.sort((a, b) => _fariCmpStr(a[0], b[0]));
          return _fariBrand("json", { kind: "object", entries });
        }
        throw "expected ',' or '}' in JSON object";
      }
    }
    throw "unexpected JSON token";
  }

  const root = parseVal(1);
  skipWs();
  if (i !== n) throw "trailing characters after JSON value";
  return root;
}

function _fariResolveSchema(sch) {
  let cur = sch;
  const seen = new Set();
  while (cur && cur.kind === "Named") {
    if (seen.has(cur.name)) _fariFail("F5-TYPE", "cyclic type schema " + cur.name);
    seen.add(cur.name);
    cur = _FARI_TYPES[cur.name];
  }
  return cur;
}

function _fariJsonRawToken(raw) {
  return { __fariRawNum: raw };
}

function _fariJsonSerialize(node) {
  if (node === null || node === undefined) return "null";
  if (typeof node === "boolean") return node ? "true" : "false";
  if (typeof node === "number") {
    if (!Number.isFinite(node)) throw "non-finite JSON number";
    return Object.is(node, -0) ? "0" : JSON.stringify(node);
  }
  if (typeof node === "string") {
    _fariUtf8Encode(node);
    return JSON.stringify(node);
  }
  if (Array.isArray(node)) {
    return "[" + node.map(_fariJsonSerialize).join(",") + "]";
  }
  if (typeof node === "object") {
    if (typeof node.__fariRawNum === "string") return node.__fariRawNum;
    const keys = Object.keys(node).sort(_fariCmpStr);
    const parts = [];
    for (const k of keys) {
      const v = node[k];
      if (v === undefined) continue;
      _fariUtf8Encode(k);
      parts.push(JSON.stringify(k) + ":" + _fariJsonSerialize(v));
    }
    return "{" + parts.join(",") + "}";
  }
  throw "unsupported JSON encode value";
}

function _fariToJsonPlain(val, schema) {
  const s = schema ? _fariResolveSchema(schema) : null;
  if (_fariBrandOf(val) === "json") {
    if (val.kind === "missing" || val.kind === "null") return null;
    if (val.kind === "bool" || val.kind === "string") return val.value;
    if (val.kind === "number") {
      if (typeof val.raw === "string" && val.raw !== "") return _fariJsonRawToken(val.raw);
      return val.value;
    }
    if (val.kind === "array") return val.value.map((el) => _fariToJsonPlain(el, null));
    if (val.kind === "object") {
      const obj = Object.create(null);
      for (const [k, v] of val.entries) {
        obj[k] = _fariToJsonPlain(v, null);
      }
      return obj;
    }
  }
  if (_fariBrandOf(val) === "presence") {
    if (val.state === "missing" || val.state === "null") return null;
    return _fariToJsonPlain(val.value, s && s.kind === "JsonPresence" ? s.elem : null);
  }
  if (!s) {
    if (val === null || val === undefined) return null;
    if (typeof val === "bigint") return _fariJsonRawToken(val.toString());
    if (val instanceof Uint8Array) return Array.from(val);
    if (Array.isArray(val)) return val.map((x) => _fariToJsonPlain(x, null));
    return val;
  }
  switch (s.kind) {
    case "Unit": return null;
    case "Bool": case "Int8": case "Int16": case "Int32": case "UInt8": case "UInt16": case "UInt32": case "Float64": case "Utf8":
      return val;
    case "Int64": case "UInt64":
      return _fariJsonRawToken(typeof val === "bigint" ? val.toString() : String(val));
    case "Fixed":
      return _fariJsonRawToken(_fariFixedToDecimal(val));
    case "Timestamp": case "Duration":
      return _fariJsonRawToken(val.value.toString());
    case "Bytes":
      return _fariBytesHexEncode(val, 0, 0, "plain", null);
    case "Seq":
      return val.map((x) => _fariToJsonPlain(x, s.elem));
    case "Set": case "Queue":
      return val.items.map((x) => _fariToJsonPlain(x, s.elem));
    case "PQueue":
      return val.items.map((x) => [_fariToJsonPlain(x.elem, s.elem), _fariToJsonPlain(x.prio, s.priority)]);
    case "Map": {
      const obj = Object.create(null);
      for (const [k, v] of val.entries) {
        const ks = typeof k === "string" ? k : (typeof k === "bigint" ? k.toString() : String(k));
        obj[ks] = _fariToJsonPlain(v, s.elem);
      }
      return obj;
    }
    case "Option":
      return val.tag === "some" ? _fariToJsonPlain(val.value, s.elem) : null;
    case "Result":
      return val.ok ? { ok: _fariToJsonPlain(val.value, s.elem) } : { err: _fariToJsonPlain(val.error, s.err) };
    case "JsonPresence":
      if (val.state === "missing" || val.state === "null") return null;
      return _fariToJsonPlain(val.value, s.elem);
    case "Tuple":
      return s.elems.map((elS, i) => _fariToJsonPlain(val[i], elS));
    case "Record": {
      const obj = Object.create(null);
      const sorted = s.fields.slice().sort((a, b) => _fariCmpStr(a.jsonName, b.jsonName));
      for (const f of sorted) {
        const fv = val[f.name];
        const fs = _fariResolveSchema(f.type);
        if (fs && fs.kind === "JsonPresence" && fv && fv.state === "missing") {
          continue;
        }
        if (f.omitIfMissing && fs && fs.kind === "Option" && (!fv || fv.tag !== "some")) {
          continue;
        }
        const enc = _fariToJsonPlain(fv, f.type);
        if (enc !== undefined) obj[f.jsonName] = enc;
      }
      return obj;
    }
    case "Choice": {
      const vname = _fariChoiceVariant(val);
      const vdef = s.variants.find((vd) => vd.name === vname);
      const obj = Object.create(null);
      obj["variant"] = vname;
      if (vdef) {
        for (const f of vdef.fields) {
          const fv = val[f.name];
          const fs = _fariResolveSchema(f.type);
          if (fs && fs.kind === "JsonPresence" && fv && fv.state === "missing") continue;
          if (f.omitIfMissing && fs && fs.kind === "Option" && (!fv || fv.tag !== "some")) continue;
          const enc = _fariToJsonPlain(fv, f.type);
          if (enc !== undefined) obj[f.jsonName] = enc;
        }
      }
      return obj;
    }
    default:
      return _fariToJsonPlain(val, null);
  }
}

function _fariJsonEncode(val, valSchema, targetKind, outMax, errVal) {
  try {
    const plain = _fariToJsonPlain(val, valSchema);
    const txt = _fariJsonSerialize(plain);
    const bytes = _fariUtf8Encode(txt);
    if (outMax > 0 && bytes.length > outMax) return _fariErr(errVal);
    return targetKind === "Bytes" ? _fariOk(bytes) : _fariOk(txt);
  } catch (_) {
    return _fariErr(errVal);
  }
}

function _fariDecodeJsonAst(ast, schema) {
  const s = _fariResolveSchema(schema);
  if (!s) throw "unresolved target schema";
  if (s.kind === "JsonValue") {
    if (!ast || ast.kind === "missing") throw "JsonValue cannot hold Missing";
    _fariValidateJsonVal(ast, 1, s.maxDepth || 0, { count: 0 }, s.max || 0, "json_decode");
    return ast;
  }
  if (s.kind === "JsonPresence") {
    if (!ast || ast.kind === "missing") return _fariBrand("presence", { state: "missing" });
    if (ast.kind === "null") return _fariBrand("presence", { state: "null" });
    return _fariBrand("presence", { state: "value", value: _fariDecodeJsonAst(ast, s.elem) });
  }
  if (!ast || ast.kind === "missing") throw "missing required value";
  switch (s.kind) {
    case "Unit":
      if (ast.kind !== "null") throw "expected null for Unit";
      return null;
    case "Bool":
      if (ast.kind !== "bool") throw "expected bool";
      return ast.value;
    case "Int8": case "Int16": case "Int32": case "Int64":
    case "UInt8": case "UInt16": case "UInt32": case "UInt64": {
      if (ast.kind !== "number") throw "expected JSON number for " + s.kind;
      let big;
      if (typeof ast.raw === "string" && ast.raw !== "") {
        if (!/^-?[0-9]+$/.test(ast.raw)) throw "expected integer JSON number";
        big = BigInt(ast.raw);
      } else {
        if (!Number.isInteger(ast.value) || !Number.isSafeInteger(ast.value)) throw "expected safe integer number";
        big = BigInt(ast.value);
      }
      return _fariFitInt(s.kind, big, "checked");
    }
    case "Float64":
      if (ast.kind !== "number") throw "expected number";
      return _fariFloatGuard(ast.value, s.nan, s.inf);
    case "Utf8": {
      if (ast.kind !== "string") throw "expected string";
      const bl = _fariUtf8Encode(ast.value).length;
      if (bl < s.min || (s.max > 0 && bl > s.max)) throw "string byte length out of bounds";
      return ast.value;
    }
    case "Bytes": {
      if (ast.kind !== "string") throw "expected JSON hex string for Bytes";
      const res = _fariBytesHexDecode(ast.value, s.min, s.max, "hex");
      if (!res.ok) throw "invalid hex bytes";
      return res.value;
    }
    case "Fixed": {
      if (ast.kind !== "number") throw "expected JSON number for Fixed";
      const lex = (typeof ast.raw === "string" && ast.raw !== "") ? ast.raw : String(ast.value);
      return _fariFixedFromDecimalStr(lex, s.scale, s.precision, s.rounding || "half_even", "checked");
    }
    case "Timestamp": case "Duration": {
      if (ast.kind !== "number") throw "expected JSON integer for " + s.kind;
      const lex = (typeof ast.raw === "string" && ast.raw !== "") ? ast.raw : String(ast.value);
      if (!/^-?[0-9]+$/.test(lex)) throw "expected integer time value";
      return _fariTimeMake(s.kind === "Timestamp" ? "timestamp" : "duration", BigInt(lex), s.unit);
    }
    case "Option":
      if (ast.kind === "null") return _fariNone();
      return _fariSome(_fariDecodeJsonAst(ast, s.elem));
    case "Result": {
      if (ast.kind !== "object" || ast.entries.length !== 1) throw "expected single-key Result object";
      const [k, v] = ast.entries[0];
      if (k === "ok") return _fariOk(_fariDecodeJsonAst(v, s.elem));
      if (k === "err") return _fariErr(_fariDecodeJsonAst(v, s.err));
      throw "expected Result key ok or err";
    }
    case "Seq": {
      if (ast.kind !== "array") throw "expected JSON array for Seq";
      if (ast.value.length < s.min || (s.max > 0 && ast.value.length > s.max)) throw "Seq length out of bounds";
      return ast.value.map((el) => _fariDecodeJsonAst(el, s.elem));
    }
    case "Map": {
      if (ast.kind !== "object") throw "expected JSON object for Map";
      if (s.max > 0 && ast.entries.length > s.max) throw "Map length exceeds max";
      let m = _fariMapNew(s.max, s.key);
      for (const [k, v] of ast.entries) {
        const kv = _fariDecodeJsonAst(_fariBrand("json", { kind: "string", value: k }), s.key);
        m = _fariMapPut(m, kv, _fariDecodeJsonAst(v, s.elem), s.max, "plain", null, s.key);
      }
      return m;
    }
    case "Set": {
      if (ast.kind !== "array") throw "expected JSON array for Set";
      let st = _fariSetNew(s.max, s.elem);
      for (const item of ast.value) st = _fariSetAdd(st, _fariDecodeJsonAst(item, s.elem), s.max, "plain", null, s.elem);
      return st;
    }
    case "Queue": {
      if (ast.kind !== "array") throw "expected JSON array for Queue";
      let q = _fariQueueNew(s.max);
      for (const item of ast.value) q = _fariQueuePush(q, _fariDecodeJsonAst(item, s.elem), s.max, "plain", null);
      return q;
    }
    case "PQueue": {
      if (ast.kind !== "array") throw "expected JSON array for PQueue";
      const cmpSch = s.priority || s.elem;
      let pq = _fariPQueueNew(s.max, s.order || "asc", cmpSch);
      const hasPrio = Boolean(s.priority);
      for (const item of ast.value) {
        if (hasPrio) {
          if (item.kind !== "array" || item.value.length !== 2) throw "expected [elem, prio] item";
          pq = _fariPQueuePush(pq, _fariDecodeJsonAst(item.value[0], s.elem), _fariDecodeJsonAst(item.value[1], s.priority), true, s.max, "plain", null, cmpSch);
        } else {
          pq = _fariPQueuePush(pq, _fariDecodeJsonAst(item, s.elem), null, false, s.max, "plain", null, cmpSch);
        }
      }
      return pq;
    }
    case "Tuple": {
      if (ast.kind !== "array" || ast.value.length !== s.elems.length) throw "expected Tuple array";
      return s.elems.map((es, i) => _fariDecodeJsonAst(ast.value[i], es));
    }
    case "Record": {
      if (ast.kind !== "object") throw "expected JSON object for Record";
      const map = new Map(ast.entries);
      const out = {};
      for (const f of s.fields) {
        const rawF = map.get(f.jsonName) || _FARI_JSON_MISSING;
        const fs = _fariResolveSchema(f.type);
        if (fs && fs.kind === "JsonPresence") {
          out[f.name] = _fariDecodeJsonAst(rawF, f.type);
        } else if (f.omitIfMissing && fs && fs.kind === "Option" && rawF.kind === "missing") {
          out[f.name] = _fariNone();
        } else {
          if (rawF.kind === "missing") throw "missing field " + f.jsonName;
          out[f.name] = _fariDecodeJsonAst(rawF, f.type);
        }
      }
      return _fariBrand("record", out);
    }
    case "Choice": {
      if (ast.kind !== "object") throw "expected JSON object for Choice";
      const map = new Map(ast.entries);
      const varN = map.get("variant");
      if (!varN || varN.kind !== "string") throw "missing Choice.variant";
      const vdef = s.variants.find((vd) => vd.name === varN.value);
      if (!vdef) throw "unknown Choice variant " + varN.value;
      const hasTagJsonField = vdef.fields.some((f) => f.jsonName === "tag");
      if (map.has("tag") && !hasTagJsonField) throw "undeclared Choice alias tag";
      const hasTagField = vdef.fields.some((f) => f.name === "tag");
      const out = hasTagField ? { __tag: vdef.tag } : { tag: vdef.name, __tag: vdef.tag };
      for (const f of vdef.fields) {
        const rawF = map.get(f.jsonName) || _FARI_JSON_MISSING;
        const fs = _fariResolveSchema(f.type);
        if (fs && fs.kind === "JsonPresence") {
          out[f.name] = _fariDecodeJsonAst(rawF, f.type);
        } else if (f.omitIfMissing && fs && fs.kind === "Option" && rawF.kind === "missing") {
          out[f.name] = _fariNone();
        } else {
          if (rawF.kind === "missing") throw "missing variant field " + f.jsonName;
          out[f.name] = _fariDecodeJsonAst(rawF, f.type);
        }
      }
      return _fariChoiceBrand(vdef.name, out);
    }
    default:
      throw "unsupported decode schema " + s.kind;
  }
}

function _fariJsonDecode(input, targetSchema, errVal) {
  try {
    let ast;
    if (_fariBrandOf(input) === "json") {
      ast = input;
    } else {
      let txt = input;
      if (input instanceof Uint8Array) {
        txt = _fariUtf8DecodeStrict(input);
        if (txt === null) return _fariErr(errVal);
      }
      const s = _fariResolveSchema(targetSchema);
      const maxD = s && s.kind === "JsonValue" ? (s.maxDepth || 0) : 0;
      const maxN = s && s.kind === "JsonValue" ? (s.max || 0) : 0;
      ast = _fariParseJsonAst(txt, maxD, maxN);
    }
    return _fariOk(_fariDecodeJsonAst(ast, targetSchema));
  } catch (_) {
    return _fariErr(errVal);
  }
}

function _fariJsonLookupField(val, field) {
  if (_fariBrandOf(val) !== "json") _fariFail("F5-JSON", "expected JsonValue");
  if (val.kind !== "object") return _FARI_JSON_MISSING;
  for (const [k, v] of val.entries) {
    if (k === field) return v;
  }
  return _FARI_JSON_MISSING;
}

function _fariJsonPresenceOf(val, field, hasField, elemSchema) {
  const target = hasField ? _fariJsonLookupField(val, field) : val;
  if (_fariBrandOf(target) !== "json") _fariFail("F5-JSON", "expected JsonValue");
  if (target.kind === "missing") return _fariBrand("presence", { state: "missing" });
  if (target.kind === "null") return _fariBrand("presence", { state: "null" });
  try {
    const decoded = elemSchema ? _fariDecodeJsonAst(target, elemSchema) : target;
    return _fariBrand("presence", { state: "value", value: decoded });
  } catch (e) {
    _fariFail("F5-JSON", String(e));
  }
}

function _fariJsonGetField(val, field, outKind, elemSchema) {
  const f = _fariJsonLookupField(val, field);
  if (outKind === "JsonPresence") return _fariJsonPresenceOf(f, "", false, elemSchema);
  if (outKind === "Option") {
    if (f.kind === "missing" || f.kind === "null") return _fariNone();
    try {
      return _fariSome(elemSchema ? _fariDecodeJsonAst(f, elemSchema) : f);
    } catch (_) {
      return _fariNone();
    }
  }
  if (f.kind === "missing" || f.kind === "null") return _FARI_JSON_NULL;
  return f;
}

function _fariValidateJsonVal(val, depth, maxDepth, nodesRef, maxNodes, path) {
  if (!val || typeof val !== "object" || _fariBrandOf(val) !== "json") {
    _fariFail("F5-TYPE", path + ": expected JsonValue");
  }
  if (val.kind === "missing") {
    _fariFail("F5-TYPE", path + ": JsonValue cannot hold Missing (use JsonPresence)");
  }
  nodesRef.count++;
  if (maxDepth > 0 && depth > maxDepth) _fariFail("F5-BOUND", path + ": json maxDepth exceeded");
  if (maxNodes > 0 && nodesRef.count > maxNodes) _fariFail("F5-BOUND", path + ": json maxNodes exceeded");
  switch (val.kind) {
    case "null":
      return;
    case "bool":
      if (typeof val.value !== "boolean") _fariFail("F5-TYPE", path + ": invalid JsonBool");
      return;
    case "number":
      if (typeof val.raw === "string" && val.raw !== "") {
        if (!/^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?$/.test(val.raw)) {
          _fariFail("F5-JSON", path + ": invalid JsonNumber");
        }
      } else if (typeof val.value !== "number" || !Number.isFinite(val.value)) {
        _fariFail("F5-JSON", path + ": non-finite JsonNumber");
      }
      return;
    case "string":
      _fariUtf8Encode(val.value);
      return;
    case "array":
      if (!Array.isArray(val.value)) _fariFail("F5-TYPE", path + ": expected array");
      for (let i = 0; i < val.value.length; i++) {
        _fariValidateJsonVal(val.value[i], depth + 1, maxDepth, nodesRef, maxNodes, path + "[" + i + "]");
      }
      return;
    case "object":
      if (!Array.isArray(val.entries)) _fariFail("F5-TYPE", path + ": expected object entries");
      for (let i = 0; i < val.entries.length; i++) {
        const pair = val.entries[i];
        if (!Array.isArray(pair) || pair.length !== 2 || typeof pair[0] !== "string") {
          _fariFail("F5-TYPE", path + ": invalid object entry");
        }
        _fariUtf8Encode(pair[0]);
        _fariValidateJsonVal(pair[1], depth + 1, maxDepth, nodesRef, maxNodes, path + "." + pair[0]);
      }
      return;
    default:
      _fariFail("F5-TYPE", path + ": invalid JsonKind " + val.kind);
  }
}

function _fariValidate(schema, val, path) {
  const s = schema ? _fariResolveSchema(schema) : null;
  if (!s) return val;
  switch (s.kind) {
    case "Unit":
      if (val !== null && val !== undefined) _fariFail("F5-TYPE", path + ": expected Unit (null)");
      return null;
    case "Never":
      _fariFail("F5-TYPE", path + ": cannot inhabit Never");
    case "Bool":
      if (typeof val !== "boolean") _fariFail("F5-TYPE", path + ": expected boolean");
      return val;
    case "Int8": case "Int16": case "Int32": case "UInt8": case "UInt16": case "UInt32": {
      if (typeof val !== "number" || !Number.isFinite(val) || !Number.isInteger(val)) {
        _fariFail("F5-TYPE", path + ": expected " + s.kind + " integer number");
      }
      const lim = _FARI_INT_LIMITS[s.kind];
      const big = BigInt(val);
      if (big < lim.min || big > lim.max) _fariFail("F5-ARITH-OVERFLOW", path + ": " + s.kind + " out of range");
      return val;
    }
    case "Int64": case "UInt64": {
      if (typeof val !== "bigint") _fariFail("F5-TYPE", path + ": expected BigInt for " + s.kind);
      const lim = _FARI_INT_LIMITS[s.kind];
      if (val < lim.min || val > lim.max) _fariFail("F5-ARITH-OVERFLOW", path + ": " + s.kind + " out of range");
      return val;
    }
    case "Fixed": {
      if (!val || typeof val !== "object" || typeof val.value !== "bigint") {
        _fariFail("F5-TYPE", path + ": expected Fixed");
      }
      if (val.scale !== s.scale) _fariFail("F5-TYPE", path + ": Fixed scale mismatch");
      _fariFixedMake(val.value, s.scale, s.precision, "checked");
      return val;
    }
    case "Float64":
      return _fariFloatGuard(val, s.nan, s.inf);
    case "Timestamp": case "Duration": {
      const wantK = s.kind === "Timestamp" ? "timestamp" : "duration";
      if (!val || typeof val !== "object" || val.kind !== wantK || typeof val.value !== "bigint" || !_FARI_TIME_NS[val.unit]) {
        _fariFail("F5-TYPE", path + ": expected " + s.kind);
      }
      if (s.unit && val.unit !== s.unit) _fariFail("F5-UNIT", path + ": unit mismatch " + val.unit + " vs " + s.unit);
      _fariFitInt("Int64", val.value, "checked");
      return val;
    }
    case "Utf8": {
      if (typeof val !== "string") _fariFail("F5-TYPE", path + ": expected string");
      const bl = _fariUtf8Encode(val).length;
      if (bl < s.min || (s.max > 0 && bl > s.max)) {
        _fariFail("F5-BOUND", path + ": utf8 byte length " + bl + " outside [" + s.min + ", " + s.max + "]");
      }
      return val;
    }
    case "Bytes":
      if (!(val instanceof Uint8Array)) _fariFail("F5-TYPE", path + ": expected Uint8Array");
      if (val.length < s.min || (s.max > 0 && val.length > s.max)) {
        _fariFail("F5-BOUND", path + ": bytes length " + val.length + " outside [" + s.min + ", " + s.max + "]");
      }
      return val;
    case "Seq":
      if (!Array.isArray(val)) _fariFail("F5-TYPE", path + ": expected Array for Seq");
      if (val.length < s.min || (s.max > 0 && val.length > s.max)) {
        _fariFail("F5-BOUND", path + ": seq length " + val.length + " outside [" + s.min + ", " + s.max + "]");
      }
      for (let i = 0; i < val.length; i++) _fariValidate(s.elem, val[i], path + "[" + i + "]");
      return val;
    case "Map":
      if (!val || typeof val !== "object" || val.kind !== "map" || !Array.isArray(val.entries)) {
        _fariFail("F5-TYPE", path + ": expected Map");
      }
      if (s.max > 0 && val.entries.length > s.max) _fariFail("F5-BOUND", path + ": map length exceeds max " + s.max);
      for (let i = 0; i < val.entries.length; i++) {
        const p = val.entries[i];
        if (!Array.isArray(p) || p.length !== 2) _fariFail("F5-TYPE", path + ": invalid Map entry");
        _fariValidate(s.key, p[0], path + ".key[" + i + "]");
        _fariValidate(s.elem, p[1], path + ".val[" + i + "]");
      }
      return val;
    case "Set":
      if (!val || typeof val !== "object" || val.kind !== "set" || !Array.isArray(val.items)) {
        _fariFail("F5-TYPE", path + ": expected Set");
      }
      if (s.max > 0 && val.items.length > s.max) _fariFail("F5-BOUND", path + ": set length exceeds max " + s.max);
      for (let i = 0; i < val.items.length; i++) _fariValidate(s.elem, val.items[i], path + "[" + i + "]");
      return val;
    case "Queue":
      if (!val || typeof val !== "object" || val.kind !== "queue" || !Array.isArray(val.items)) {
        _fariFail("F5-TYPE", path + ": expected Queue");
      }
      if (s.max > 0 && val.items.length > s.max) _fariFail("F5-BOUND", path + ": queue length exceeds max " + s.max);
      for (let i = 0; i < val.items.length; i++) _fariValidate(s.elem, val.items[i], path + "[" + i + "]");
      return val;
    case "PQueue":
      if (!val || typeof val !== "object" || val.kind !== "pqueue" || !Array.isArray(val.items)) {
        _fariFail("F5-TYPE", path + ": expected PQueue");
      }
      if (s.max > 0 && val.items.length > s.max) _fariFail("F5-BOUND", path + ": pqueue length exceeds max " + s.max);
      for (let i = 0; i < val.items.length; i++) {
        const it = val.items[i];
        _fariValidate(s.elem, it && it.elem, path + "[" + i + "].elem");
        if (s.priority) _fariValidate(s.priority, it && it.prio, path + "[" + i + "].prio");
      }
      return val;
    case "Arena":
      if (!val || typeof val !== "object" || val.kind !== "arena" || !Array.isArray(val.items)) {
        _fariFail("F5-TYPE", path + ": expected Arena");
      }
      if (s.max > 0 && val.items.length > s.max) _fariFail("F5-BOUND", path + ": arena length exceeds max " + s.max);
      for (let i = 0; i < val.items.length; i++) _fariValidate(s.elem, val.items[i], path + "[" + i + "]");
      return val;
    case "Ref":
      if (!val || typeof val !== "object" || val.kind !== "ref" || typeof val.arena !== "string" || typeof val.index !== "number" || !Number.isInteger(val.index) || val.index < 0) {
        _fariFail("F5-TYPE", path + ": expected Ref");
      }
      return val;
    case "Option":
      if (!val || typeof val !== "object" || (val.tag !== "none" && val.tag !== "some")) {
        _fariFail("F5-TYPE", path + ": expected Option");
      }
      if (val.tag === "some") _fariValidate(s.elem, val.value, path + ".some");
      return val;
    case "Result":
      if (!val || typeof val !== "object" || typeof val.ok !== "boolean") {
        _fariFail("F5-TYPE", path + ": expected Result");
      }
      if (val.ok) _fariValidate(s.elem, val.value, path + ".ok");
      else _fariValidate(s.err, val.error, path + ".err");
      return val;
    case "JsonPresence":
      if (!val || typeof val !== "object" || (val.state !== "missing" && val.state !== "null" && val.state !== "value")) {
        _fariFail("F5-TYPE", path + ": expected JsonPresence");
      }
      if (val.state === "value") _fariValidate(s.elem, val.value, path + ".value");
      return val;
    case "JsonValue":
      _fariValidateJsonVal(val, 1, s.maxDepth || 0, { count: 0 }, s.max || 0, path);
      return val;
    case "Tuple":
      if (!Array.isArray(val) || val.length !== s.elems.length) {
        _fariFail("F5-TYPE", path + ": expected Tuple of length " + s.elems.length);
      }
      for (let i = 0; i < s.elems.length; i++) _fariValidate(s.elems[i], val[i], path + "[" + i + "]");
      return val;
    case "Record":
      if (!val || typeof val !== "object" || Array.isArray(val)) {
        _fariFail("F5-TYPE", path + ": expected Record object");
      }
      for (const f of s.fields) {
        if (!Object.prototype.hasOwnProperty.call(val, f.name)) {
          _fariFail("F5-TYPE", path + ": missing record field " + f.name);
        }
        _fariValidate(f.type, val[f.name], path + "." + f.name);
      }
      return val;
    case "Choice": {
      const vname = _fariChoiceVariant(val);
      if (!val || typeof val !== "object" || Array.isArray(val) || typeof vname !== "string") {
        _fariFail("F5-TYPE", path + ": expected Choice object");
      }
      const vdef = s.variants.find((vd) => vd.name === vname);
      if (!vdef) _fariFail("F5-TYPE", path + ": unknown Choice variant " + vname);
      for (const f of vdef.fields) {
        if (!Object.prototype.hasOwnProperty.call(val, f.name)) {
          _fariFail("F5-TYPE", path + ": missing variant field " + f.name);
        }
        _fariValidate(f.type, val[f.name], path + "." + vname + "." + f.name);
      }
      return val;
    }
    case "Closure":
      if (!val || typeof val !== "object" || val.__closure !== true) {
        _fariFail("F5-TYPE", path + ": expected Closure");
      }
      return val;
    default:
      return val;
  }
}

const _FARI_MAX_LOOP_STEPS = 65536n;
const _FARI_MAX_ALLOC_BYTES = 2097152n;

const _FARI_SCH_0 = {"kind":"Int64"};
const _FARI_SCH_1 = {"kind":"Utf8","min":0,"max":32};
const _FARI_SCH_2 = {"kind":"Bool"};
const _FARI_SCH_3 = {"kind":"UInt64"};
const _FARI_SCH_4 = {"kind":"Utf8","min":0,"max":16};
const _FARI_SCH_5 = {"kind":"Utf8","min":0,"max":128};
const _FARI_SCH_6 = {"kind":"Utf8","min":0,"max":256};

const _FARI_TYPES = Object.create(null);
_FARI_TYPES["BuildsState"] = {"kind":"Record","name":"BuildsState","fields":[{"name":"rule","jsonName":"rule","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}},{"name":"newest","jsonName":"newest","omitIfMissing":false,"type":{"kind":"Int64"}},{"name":"now","jsonName":"now","omitIfMissing":false,"type":{"kind":"Seq","min":0,"max":16,"elem":{"kind":"Int64"}}},{"name":"next","jsonName":"next","omitIfMissing":false,"type":{"kind":"Seq","min":0,"max":256,"elem":{"kind":"Int64"}}},{"name":"done","jsonName":"done","omitIfMissing":false,"type":{"kind":"Seq","min":0,"max":256,"elem":{"kind":"Int64"}}},{"name":"drop","jsonName":"drop","omitIfMissing":false,"type":{"kind":"Seq","min":0,"max":256,"elem":{"kind":"Int64"}}}]};
_FARI_TYPES["BuildsStep"] = {"kind":"Record","name":"BuildsStep","fields":[{"name":"state","jsonName":"state","omitIfMissing":false,"type":{"kind":"Named","name":"BuildsState"}},{"name":"message","jsonName":"message","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":256}}]};
_FARI_TYPES["CallsStep"] = {"kind":"Record","name":"CallsStep","fields":[{"name":"calls","jsonName":"calls","omitIfMissing":false,"type":{"kind":"Int64"}},{"name":"repeat_text","jsonName":"repeat_text","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":128}},{"name":"message","jsonName":"message","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":256}},{"name":"eyes","jsonName":"eyes","omitIfMissing":false,"type":{"kind":"Utf8","min":0,"max":16}}]};

function _fariCallClosure(cl, ...args) {
  if (!cl || !cl.__closure) _fariFail("F5-TYPE", "expected closure");
  _fariFail("F5-TARGET", "unknown closure id " + cl.id);
}

function digit_utf8(d) {
  const _fari_ms_1 = d;
  let _fari_mr_2 = undefined;
  let _fari_mmatched_3 = false;
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, 0n)) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "0";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, 1n)) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "1";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, 2n)) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "2";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, 3n)) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "3";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, 4n)) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "4";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, 5n)) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "5";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, 6n)) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "6";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, 7n)) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "7";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, 8n)) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "8";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (_fariEqTyped(_FARI_SCH_0, _fari_ms_1, 9n)) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "9";
      }
    }
  }
  if (!_fari_mmatched_3) {
    if (true) {
      if (true) {
        _fari_mmatched_3 = true;
        _fari_mr_2 = "0";
      }
    }
  }
  if (!_fari_mmatched_3) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_2;
}

function int64_to_utf8(n) {
  const _fari_op_4 = n;
  if (_fariEqTyped(_FARI_SCH_0, _fari_op_4, 0n)) {
    return "0";
  }
  const _fari_op_5 = n;
  const neg = (_fariCmpTyped(_FARI_SCH_0, _fari_op_5, 0n) < 0);
  let _fari_if_6;
  if (neg) {
    const _fari_op_7 = n;
    let _fari_if_8;
    if (_fariEqTyped(_FARI_SCH_0, _fari_op_7, -9223372036854775808n)) {
      _fari_if_8 = 9223372036854775807n;
    } else {
      _fari_if_8 = _fariIntSub("Int64", 0n, n, "checked");
    }
    _fari_if_6 = _fari_if_8;
  } else {
    _fari_if_6 = n;
  }
  const abs_start = _fari_if_6;
  let v = abs_start;
  let acc = "";
  let _fari_rep_res_9 = null;
  let _fari_rep_brk_10 = false;
  _fari_rep_1: for (let _fari_rit_11 = 0n; _fari_rit_11 < 24n; _fari_rit_11++) {
    const prev_v = v;
    const prev_acc = acc;
    const _fari_op_12 = prev_v;
    if ((_fariCmpTyped(_FARI_SCH_0, _fari_op_12, 0n) <= 0)) {
      _fari_rep_res_9 = prev_acc;
      _fari_rep_brk_10 = true;
      break _fari_rep_1;
    }
    const _fari_op_13 = prev_v;
    const rem = _fariIntMod("Int64", _fari_op_13, 10n, "checked");
    const _fari_op_14 = prev_v;
    const next_v = _fariIntDiv("Int64", _fari_op_14, 10n, "checked");
    const _fari_call_15 = digit_utf8(rem);
    const _fari_op_16 = _fari_call_15;
    const _fari_op_17 = _fariStrConcat(_fari_op_16, prev_acc, 0, 26, "plain", null);
    const next_acc = _fariStrByteSlice(_fari_op_17, 0n, 24n, 0, 24, "plain", null);
    const _fari_cont_18 = next_v;
    const _fari_cont_19 = next_acc;
    v = _fari_cont_18;
    acc = _fari_cont_19;
    continue _fari_rep_1;
  }
  if (!_fari_rep_brk_10) _fariFail("F5-BOUND", "repeat exited after MaxIters without break value");
  const digits = _fari_rep_res_9;
  let _fari_if_20;
  if (neg) {
    const _fari_op_21 = _fariStrConcat("-", digits, 0, 25, "plain", null);
    _fari_if_20 = _fariStrByteSlice(_fari_op_21, 0n, 32n, 0, 32, "plain", null);
  } else {
    const _fari_op_22 = digits;
    _fari_if_20 = _fariStrByteSlice(_fari_op_22, 0n, 32n, 0, 32, "plain", null);
  }
  return _fari_if_20;
}

function append_i64_6(xs, v) {
  const _fari_op_23 = xs;
  const r = _fariSeqAppend(_fari_op_23, v, 0, 6, "result", null);
  const _fari_ms_24 = r;
  let _fari_mr_25 = undefined;
  let _fari_mmatched_26 = false;
  if (!_fari_mmatched_26) {
    if (_fari_ms_24 && (_fariBrandOf(_fari_ms_24) === "result" || _fariBrandOf(_fari_ms_24) === undefined) && _fari_ms_24.ok === true) {
      const out = _fari_ms_24.value;
      if (true) {
        _fari_mmatched_26 = true;
        _fari_mr_25 = out;
      }
    }
  }
  if (!_fari_mmatched_26) {
    if (_fari_ms_24 && (_fariBrandOf(_fari_ms_24) === "result" || _fariBrandOf(_fari_ms_24) === undefined) && _fari_ms_24.ok === false) {
      if (true) {
        _fari_mmatched_26 = true;
        _fari_mr_25 = xs;
      }
    }
  }
  if (!_fari_mmatched_26) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_25;
}

function append_i64_256(xs, v) {
  const _fari_op_27 = xs;
  const r = _fariSeqAppend(_fari_op_27, v, 0, 256, "result", null);
  const _fari_ms_28 = r;
  let _fari_mr_29 = undefined;
  let _fari_mmatched_30 = false;
  if (!_fari_mmatched_30) {
    if (_fari_ms_28 && (_fariBrandOf(_fari_ms_28) === "result" || _fariBrandOf(_fari_ms_28) === undefined) && _fari_ms_28.ok === true) {
      const out = _fari_ms_28.value;
      if (true) {
        _fari_mmatched_30 = true;
        _fari_mr_29 = out;
      }
    }
  }
  if (!_fari_mmatched_30) {
    if (_fari_ms_28 && (_fariBrandOf(_fari_ms_28) === "result" || _fariBrandOf(_fari_ms_28) === undefined) && _fari_ms_28.ok === false) {
      if (true) {
        _fari_mmatched_30 = true;
        _fari_mr_29 = xs;
      }
    }
  }
  if (!_fari_mmatched_30) _fariFail("F5-COVER", "non-exhaustive match at runtime");
  return _fari_mr_29;
}

function recovery_answer_key(found, may_send, spots_duplicates) {
  found = _fariValidate(_FARI_SCH_1, found, "found");
  may_send = _fariValidate(_FARI_SCH_2, may_send, "may_send");
  spots_duplicates = _fariValidate(_FARI_SCH_2, spots_duplicates, "spots_duplicates");
  let _fari_if_31;
  if (may_send) {
    _fari_if_31 = 2n;
  } else {
    _fari_if_31 = 0n;
  }
  const send_bit = _fari_if_31;
  let _fari_if_32;
  if (spots_duplicates) {
    _fari_if_32 = 1n;
  } else {
    _fari_if_32 = 0n;
  }
  const dedup_bit = _fari_if_32;
  const _fari_op_33 = send_bit;
  const col = _fariIntAdd("Int64", _fari_op_33, dedup_bit, "checked");
  const _fari_op_34 = found;
  if (_fariEqTyped(_FARI_SCH_1, _fari_op_34, "applied")) {
    return "applied";
  }
  const _fari_op_35 = found;
  if (_fariEqTyped(_FARI_SCH_1, _fari_op_35, "rejected")) {
    return "rejected";
  }
  const _fari_op_36 = found;
  if (_fariEqTyped(_FARI_SCH_1, _fari_op_36, "pending")) {
    return "observe";
  }
  const _fari_op_37 = found;
  if (_fariEqTyped(_FARI_SCH_1, _fari_op_37, "absent")) {
    const _fari_op_38 = col;
    let _fari_if_39;
    if ((_fariCmpTyped(_FARI_SCH_0, _fari_op_38, 2n) >= 0)) {
      _fari_if_39 = "absent-retry";
    } else {
      _fari_if_39 = "absent-hold";
    }
    return _fari_if_39;
  }
  const _fari_op_40 = found;
  if (_fariEqTyped(_FARI_SCH_1, _fari_op_40, "uncertain")) {
    const _fari_op_41 = col;
    if ((_fariCmpTyped(_FARI_SCH_0, _fari_op_41, 2n) < 0)) {
      return "uncertain-shut";
    }
    const _fari_op_42 = col;
    if (_fariEqTyped(_FARI_SCH_0, _fari_op_42, 2n)) {
      return "uncertain-twice";
    }
    return "uncertain-retry";
  }
  return "uncertain-shut";
}

function slice_tail6(xs) {
  const n = BigInt(xs.length);
  const _fari_op_43 = n;
  let _fari_if_44;
  if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_43, 6n) > 0)) {
    const _fari_op_45 = n;
    _fari_if_44 = _fariIntSub("UInt64", _fari_op_45, 6n, "checked");
  } else {
    _fari_if_44 = 0n;
  }
  const start = _fari_if_44;
  let i = start;
  const _fari_seq_46 = [];
  let out = _fari_seq_46;
  let _fari_rep_res_47 = null;
  let _fari_rep_brk_48 = false;
  _fari_rep_2: for (let _fari_rit_49 = 0n; _fari_rit_49 < 7n; _fari_rit_49++) {
    const prev_i = i;
    const prev_out = out;
    const _fari_op_50 = prev_i;
    if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_50, n) >= 0)) {
      _fari_rep_res_47 = prev_out;
      _fari_rep_brk_48 = true;
      break _fari_rep_2;
    }
    const _fari_op_51 = xs;
    const _fari_op_52 = _fariSeqGet(_fari_op_51, prev_i, "option", null);
    let _fari_uwo_53;
    if (_fari_op_52 && (_fariBrandOf(_fari_op_52) === "option" || _fariBrandOf(_fari_op_52) === undefined) && _fari_op_52.tag === "some") {
      _fari_uwo_53 = _fari_op_52.value;
    } else {
      _fari_uwo_53 = 0n;
    }
    const v = _fari_uwo_53;
    const _fari_op_54 = prev_i;
    const _fari_cont_55 = _fariIntAdd("UInt64", _fari_op_54, 1n, "checked");
    const _fari_op_56 = prev_out;
    const _fari_call_57 = append_i64_6(_fari_op_56, v);
    const _fari_cont_58 = _fari_call_57;
    i = _fari_cont_55;
    out = _fari_cont_58;
    continue _fari_rep_2;
  }
  if (!_fari_rep_brk_48) _fariFail("F5-BOUND", "repeat exited after MaxIters without break value");
  return _fari_rep_res_47;
}

function slice_head6(xs) {
  const n = BigInt(xs.length);
  const _fari_op_59 = n;
  let _fari_if_60;
  if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_59, 6n) > 0)) {
    _fari_if_60 = 6n;
  } else {
    _fari_if_60 = n;
  }
  const lim = _fari_if_60;
  let i = 0n;
  const _fari_seq_61 = [];
  let out = _fari_seq_61;
  let _fari_rep_res_62 = null;
  let _fari_rep_brk_63 = false;
  _fari_rep_3: for (let _fari_rit_64 = 0n; _fari_rit_64 < 7n; _fari_rit_64++) {
    const prev_i = i;
    const prev_out = out;
    const _fari_op_65 = prev_i;
    if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_65, lim) >= 0)) {
      _fari_rep_res_62 = prev_out;
      _fari_rep_brk_63 = true;
      break _fari_rep_3;
    }
    const _fari_op_66 = xs;
    const _fari_op_67 = _fariSeqGet(_fari_op_66, prev_i, "option", null);
    let _fari_uwo_68;
    if (_fari_op_67 && (_fariBrandOf(_fari_op_67) === "option" || _fariBrandOf(_fari_op_67) === undefined) && _fari_op_67.tag === "some") {
      _fari_uwo_68 = _fari_op_67.value;
    } else {
      _fari_uwo_68 = 0n;
    }
    const v = _fari_uwo_68;
    const _fari_op_69 = prev_i;
    const _fari_cont_70 = _fariIntAdd("UInt64", _fari_op_69, 1n, "checked");
    const _fari_op_71 = prev_out;
    const _fari_call_72 = append_i64_6(_fari_op_71, v);
    const _fari_cont_73 = _fari_call_72;
    i = _fari_cont_70;
    out = _fari_cont_73;
    continue _fari_rep_3;
  }
  if (!_fari_rep_brk_63) _fariFail("F5-BOUND", "repeat exited after MaxIters without break value");
  return _fari_rep_res_62;
}

function slice_now_tail6(xs) {
  const n = BigInt(xs.length);
  const _fari_op_74 = n;
  let _fari_if_75;
  if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_74, 6n) > 0)) {
    const _fari_op_76 = n;
    _fari_if_75 = _fariIntSub("UInt64", _fari_op_76, 6n, "checked");
  } else {
    _fari_if_75 = 0n;
  }
  const start = _fari_if_75;
  let i = start;
  const _fari_seq_77 = [];
  let out = _fari_seq_77;
  let _fari_rep_res_78 = null;
  let _fari_rep_brk_79 = false;
  _fari_rep_4: for (let _fari_rit_80 = 0n; _fari_rit_80 < 7n; _fari_rit_80++) {
    const prev_i = i;
    const prev_out = out;
    const _fari_op_81 = prev_i;
    if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_81, n) >= 0)) {
      _fari_rep_res_78 = prev_out;
      _fari_rep_brk_79 = true;
      break _fari_rep_4;
    }
    const _fari_op_82 = xs;
    const _fari_op_83 = _fariSeqGet(_fari_op_82, prev_i, "option", null);
    let _fari_uwo_84;
    if (_fari_op_83 && (_fariBrandOf(_fari_op_83) === "option" || _fariBrandOf(_fari_op_83) === undefined) && _fari_op_83.tag === "some") {
      _fari_uwo_84 = _fari_op_83.value;
    } else {
      _fari_uwo_84 = 0n;
    }
    const v = _fari_uwo_84;
    const _fari_op_85 = prev_i;
    const _fari_cont_86 = _fariIntAdd("UInt64", _fari_op_85, 1n, "checked");
    const _fari_op_87 = prev_out;
    const _fari_call_88 = append_i64_6(_fari_op_87, v);
    const _fari_cont_89 = _fari_call_88;
    i = _fari_cont_86;
    out = _fari_cont_89;
    continue _fari_rep_4;
  }
  if (!_fari_rep_brk_79) _fariFail("F5-BOUND", "repeat exited after MaxIters without break value");
  return _fari_rep_res_78;
}

function keep_last_n_256(xs, keep) {
  const n = BigInt(xs.length);
  const _fari_op_90 = n;
  let _fari_if_91;
  if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_90, keep) > 0)) {
    const _fari_op_92 = n;
    _fari_if_91 = _fariIntSub("UInt64", _fari_op_92, keep, "checked");
  } else {
    _fari_if_91 = 0n;
  }
  const start = _fari_if_91;
  let i = start;
  const _fari_seq_93 = [];
  let out = _fari_seq_93;
  let _fari_rep_res_94 = null;
  let _fari_rep_brk_95 = false;
  _fari_rep_5: for (let _fari_rit_96 = 0n; _fari_rit_96 < 257n; _fari_rit_96++) {
    const prev_i = i;
    const prev_out = out;
    const _fari_op_97 = prev_i;
    if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_97, n) >= 0)) {
      _fari_rep_res_94 = prev_out;
      _fari_rep_brk_95 = true;
      break _fari_rep_5;
    }
    const _fari_op_98 = xs;
    const _fari_op_99 = _fariSeqGet(_fari_op_98, prev_i, "option", null);
    let _fari_uwo_100;
    if (_fari_op_99 && (_fariBrandOf(_fari_op_99) === "option" || _fariBrandOf(_fari_op_99) === undefined) && _fari_op_99.tag === "some") {
      _fari_uwo_100 = _fari_op_99.value;
    } else {
      _fari_uwo_100 = 0n;
    }
    const v = _fari_uwo_100;
    const _fari_op_101 = prev_i;
    const _fari_cont_102 = _fariIntAdd("UInt64", _fari_op_101, 1n, "checked");
    const _fari_op_103 = prev_out;
    const _fari_call_104 = append_i64_256(_fari_op_103, v);
    const _fari_cont_105 = _fari_call_104;
    i = _fari_cont_102;
    out = _fari_cont_105;
    continue _fari_rep_5;
  }
  if (!_fari_rep_brk_95) _fariFail("F5-BOUND", "repeat exited after MaxIters without break value");
  return _fari_rep_res_94;
}

function push_tail_256(xs, v) {
  const _fari_op_106 = BigInt(xs.length);
  let _fari_if_107;
  if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_106, 256n) >= 0)) {
    const _fari_op_108 = xs;
    const _fari_call_109 = keep_last_n_256(_fari_op_108, 128n);
    _fari_if_107 = _fari_call_109;
  } else {
    _fari_if_107 = xs;
  }
  const base = _fari_if_107;
  const _fari_op_110 = base;
  const _fari_call_111 = append_i64_256(_fari_op_110, v);
  return _fari_call_111;
}

function concat_tail_256(xs, ys) {
  const ny = BigInt(ys.length);
  let i = 0n;
  let acc = xs;
  let _fari_rep_res_112 = null;
  let _fari_rep_brk_113 = false;
  _fari_rep_6: for (let _fari_rit_114 = 0n; _fari_rit_114 < 257n; _fari_rit_114++) {
    const prev_i = i;
    const prev_acc = acc;
    const _fari_op_115 = prev_i;
    if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_115, ny) >= 0)) {
      _fari_rep_res_112 = prev_acc;
      _fari_rep_brk_113 = true;
      break _fari_rep_6;
    }
    const _fari_op_116 = ys;
    const _fari_op_117 = _fariSeqGet(_fari_op_116, prev_i, "option", null);
    let _fari_uwo_118;
    if (_fari_op_117 && (_fariBrandOf(_fari_op_117) === "option" || _fariBrandOf(_fari_op_117) === undefined) && _fari_op_117.tag === "some") {
      _fari_uwo_118 = _fari_op_117.value;
    } else {
      _fari_uwo_118 = 0n;
    }
    const v = _fari_uwo_118;
    const _fari_op_119 = prev_i;
    const _fari_cont_120 = _fariIntAdd("UInt64", _fari_op_119, 1n, "checked");
    const _fari_op_121 = prev_acc;
    const _fari_call_122 = push_tail_256(_fari_op_121, v);
    const _fari_cont_123 = _fari_call_122;
    i = _fari_cont_120;
    acc = _fari_cont_123;
    continue _fari_rep_6;
  }
  if (!_fari_rep_brk_113) _fariFail("F5-BOUND", "repeat exited after MaxIters without break value");
  return _fari_rep_res_112;
}

function drop_first_256(xs) {
  const n = BigInt(xs.length);
  const _fari_op_124 = n;
  if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_124, 1n) <= 0)) {
    const _fari_seq_125 = [];
    return _fari_seq_125;
  }
  let i = 1n;
  const _fari_seq_126 = [];
  let out = _fari_seq_126;
  let _fari_rep_res_127 = null;
  let _fari_rep_brk_128 = false;
  _fari_rep_7: for (let _fari_rit_129 = 0n; _fari_rit_129 < 257n; _fari_rit_129++) {
    const prev_i = i;
    const prev_out = out;
    const _fari_op_130 = prev_i;
    if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_130, n) >= 0)) {
      _fari_rep_res_127 = prev_out;
      _fari_rep_brk_128 = true;
      break _fari_rep_7;
    }
    const _fari_op_131 = xs;
    const _fari_op_132 = _fariSeqGet(_fari_op_131, prev_i, "option", null);
    let _fari_uwo_133;
    if (_fari_op_132 && (_fariBrandOf(_fari_op_132) === "option" || _fariBrandOf(_fari_op_132) === undefined) && _fari_op_132.tag === "some") {
      _fari_uwo_133 = _fari_op_132.value;
    } else {
      _fari_uwo_133 = 0n;
    }
    const v = _fari_uwo_133;
    const _fari_op_134 = prev_i;
    const _fari_cont_135 = _fariIntAdd("UInt64", _fari_op_134, 1n, "checked");
    const _fari_op_136 = prev_out;
    const _fari_call_137 = append_i64_256(_fari_op_136, v);
    const _fari_cont_138 = _fari_call_137;
    i = _fari_cont_135;
    out = _fari_cont_138;
    continue _fari_rep_7;
  }
  if (!_fari_rep_brk_128) _fariFail("F5-BOUND", "repeat exited after MaxIters without break value");
  return _fari_rep_res_127;
}

function builds_start(rule) {
  rule = _fariValidate(_FARI_SCH_4, rule, "rule");
  const _fari_op_139 = rule;
  const latest = _fariEqTyped(_FARI_SCH_4, _fari_op_139, "latest");
  let _fari_if_140;
  if (latest) {
    const _fari_seq_141 = [19n];
    _fari_if_140 = _fari_seq_141;
  } else {
    const _fari_seq_142 = [18n, 19n];
    _fari_if_140 = _fari_seq_142;
  }
  const next_list = _fari_if_140;
  let _fari_if_143;
  if (latest) {
    const _fari_seq_144 = [18n];
    _fari_if_143 = _fari_seq_144;
  } else {
    const _fari_seq_145 = [];
    _fari_if_143 = _fari_seq_145;
  }
  const drop_list = _fari_if_143;
  let _fari_if_146;
  if (latest) {
    _fari_if_146 = "It’s reading build 17, but build 19 has already replaced it. Build 18 never needs reading. Try finishing this one.";
  } else {
    _fari_if_146 = "It promised to read all three, so builds 18 and 19 wait their turn. Try finishing this one.";
  }
  const msg = _fari_if_146;
  const _fari_op_147 = rule;
  const _fari_seq_148 = [17n];
  const _fari_op_149 = _fari_seq_148;
  const _fari_op_150 = next_list;
  const _fari_seq_151 = [];
  const _fari_op_152 = _fari_seq_151;
  const _fari_rec_153 = _fariBrand("record", { rule: _fari_op_147, newest: 19n, now: _fari_op_149, next: _fari_op_150, done: _fari_op_152, drop: drop_list });
  const _fari_op_154 = _fari_rec_153;
  const _fari_rec_155 = _fariBrand("record", { state: _fari_op_154, message: msg });
  return _fari_rec_155;
}

function builds_arrive(st) {
  st = _fariValidate(_FARI_TYPES["BuildsState"], st, "st");
  const _fari_op_156 = st.newest;
  const build = _fariIntAdd("Int64", _fari_op_156, 1n, "checked");
  const _fari_call_157 = int64_to_utf8(build);
  const build_s = _fari_call_157;
  const _fari_op_158 = BigInt(st.now.length);
  if (_fariEqTyped(_FARI_SCH_3, _fari_op_158, 0n)) {
    const _fari_op_159 = build_s;
    const _fari_op_160 = _fariStrConcat("Build ", _fariStrConcat(_fari_op_159, " arrived, and nobody was busy. It’s being read.", 0, 81, "plain", null), 0, 87, "plain", null);
    const msg = _fariStrByteSlice(_fari_op_160, 0n, 256n, 0, 256, "plain", null);
    const _fari_op_161 = st.rule;
    const _fari_op_162 = build;
    const _fari_seq_163 = [build];
    const _fari_op_164 = _fari_seq_163;
    const _fari_op_165 = st.next;
    const _fari_op_166 = st.done;
    const _fari_rec_167 = _fariBrand("record", { rule: _fari_op_161, newest: _fari_op_162, now: _fari_op_164, next: _fari_op_165, done: _fari_op_166, drop: st.drop });
    const _fari_op_168 = _fari_rec_167;
    const _fari_rec_169 = _fariBrand("record", { state: _fari_op_168, message: msg });
    return _fari_rec_169;
  }
  const _fari_op_170 = st.now;
  const _fari_op_171 = _fariSeqGet(_fari_op_170, 0n, "option", null);
  let _fari_uwo_172;
  if (_fari_op_171 && (_fariBrandOf(_fari_op_171) === "option" || _fariBrandOf(_fari_op_171) === undefined) && _fari_op_171.tag === "some") {
    _fari_uwo_172 = _fari_op_171.value;
  } else {
    _fari_uwo_172 = 0n;
  }
  const _fari_call_173 = int64_to_utf8(_fari_uwo_172);
  const cur_s = _fari_call_173;
  const _fari_op_174 = st.rule;
  if (_fariEqTyped(_FARI_SCH_4, _fari_op_174, "latest")) {
    const _fari_op_175 = BigInt(st.next.length);
    let _fari_if_176;
    if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_175, 0n) > 0)) {
      const _fari_op_177 = st.next;
      const _fari_op_178 = _fariSeqGet(_fari_op_177, 0n, "option", null);
      let _fari_uwo_179;
      if (_fari_op_178 && (_fariBrandOf(_fari_op_178) === "option" || _fariBrandOf(_fari_op_178) === undefined) && _fari_op_178.tag === "some") {
        _fari_uwo_179 = _fari_op_178.value;
      } else {
        _fari_uwo_179 = 0n;
      }
      const _fari_call_180 = int64_to_utf8(_fari_uwo_179);
      const _fari_op_181 = _fari_call_180;
      const _fari_op_182 = _fariStrConcat(" Build ", _fariStrConcat(_fari_op_181, " never needs reading.", 0, 53, "plain", null), 0, 60, "plain", null);
      _fari_if_176 = _fariStrByteSlice(_fari_op_182, 0n, 64n, 0, 64, "plain", null);
    } else {
      _fari_if_176 = "";
    }
    const skipped = _fari_if_176;
    const _fari_op_183 = build_s;
    const _fari_op_184 = _fariStrConcat("Build ", _fariStrConcat(_fari_op_183, " is the one to read next.", 0, 57, "plain", null), 0, 63, "plain", null);
    const p1 = _fariStrByteSlice(_fari_op_184, 0n, 128n, 0, 128, "plain", null);
    const _fari_op_185 = cur_s;
    const _fari_op_186 = _fariStrConcat(" Whatever comes of build ", _fariStrConcat(_fari_op_185, " is already out of date.", 0, 56, "plain", null), 0, 81, "plain", null);
    const p2 = _fariStrByteSlice(_fari_op_186, 0n, 128n, 0, 128, "plain", null);
    const _fari_op_187 = p1;
    const _fari_op_188 = skipped;
    const _fari_op_189 = _fariStrConcat(_fari_op_187, _fariStrConcat(_fari_op_188, p2, 0, 192, "plain", null), 0, 320, "plain", null);
    const msg_2 = _fariStrByteSlice(_fari_op_189, 0n, 256n, 0, 256, "plain", null);
    const _fari_op_190 = st.rule;
    const _fari_op_191 = build;
    const _fari_op_192 = st.now;
    const _fari_seq_193 = [build];
    const _fari_op_194 = _fari_seq_193;
    const _fari_op_195 = st.done;
    const _fari_op_196 = st.drop;
    const _fari_call_197 = concat_tail_256(_fari_op_196, st.next);
    const _fari_rec_198 = _fariBrand("record", { rule: _fari_op_190, newest: _fari_op_191, now: _fari_op_192, next: _fari_op_194, done: _fari_op_195, drop: _fari_call_197 });
    const _fari_op_199 = _fari_rec_198;
    const _fari_rec_200 = _fariBrand("record", { state: _fari_op_199, message: msg_2 });
    return _fari_rec_200;
  }
  const _fari_op_201 = BigInt(st.next.length);
  let _fari_if_202;
  if ((_fariCmpTyped(_FARI_SCH_3, _fari_op_201, 256n) < 0)) {
    const _fari_op_203 = st.next;
    const _fari_call_204 = append_i64_256(_fari_op_203, build);
    _fari_if_202 = _fari_call_204;
  } else {
    _fari_if_202 = st.next;
  }
  const next_q = _fari_if_202;
  const _fari_op_205 = build_s;
  const _fari_op_206 = _fariStrConcat("Build ", _fariStrConcat(_fari_op_205, " waits its turn. Build ", 0, 55, "plain", null), 0, 61, "plain", null);
  const p1_2 = _fariStrByteSlice(_fari_op_206, 0n, 128n, 0, 128, "plain", null);
  const _fari_op_207 = p1_2;
  const _fari_op_208 = cur_s;
  const _fari_op_209 = _fariStrConcat(_fari_op_207, _fariStrConcat(_fari_op_208, " still gets finished.", 0, 53, "plain", null), 0, 181, "plain", null);
  const msg_3 = _fariStrByteSlice(_fari_op_209, 0n, 256n, 0, 256, "plain", null);
  const _fari_op_210 = st.rule;
  const _fari_op_211 = build;
  const _fari_op_212 = st.now;
  const _fari_op_213 = next_q;
  const _fari_op_214 = st.done;
  const _fari_rec_215 = _fariBrand("record", { rule: _fari_op_210, newest: _fari_op_211, now: _fari_op_212, next: _fari_op_213, done: _fari_op_214, drop: st.drop });
  const _fari_op_216 = _fari_rec_215;
  const _fari_rec_217 = _fariBrand("record", { state: _fari_op_216, message: msg_3 });
  return _fari_rec_217;
}

function builds_finish(st) {
  st = _fariValidate(_FARI_TYPES["BuildsState"], st, "st");
  const _fari_op_218 = BigInt(st.now.length);
  if (_fariEqTyped(_FARI_SCH_3, _fari_op_218, 0n)) {
    const _fari_op_219 = st;
    const _fari_rec_220 = _fariBrand("record", { state: _fari_op_219, message: "There’s nothing to finish. Wait for another build." });
    return _fari_rec_220;
  }
  const _fari_op_221 = st.now;
  const _fari_op_222 = _fariSeqGet(_fari_op_221, 0n, "option", null);
  let _fari_uwo_223;
  if (_fari_op_222 && (_fariBrandOf(_fari_op_222) === "option" || _fariBrandOf(_fari_op_222) === undefined) && _fari_op_222.tag === "some") {
    _fari_uwo_223 = _fari_op_222.value;
  } else {
    _fari_uwo_223 = 0n;
  }
  const build = _fari_uwo_223;
  const _fari_call_224 = int64_to_utf8(build);
  const build_s = _fari_call_224;
  const _fari_op_225 = BigInt(st.next.length);
  const has_next = (_fariCmpTyped(_FARI_SCH_3, _fari_op_225, 0n) > 0);
  const _fari_op_226 = st.rule;
  let _fari_and_227 = false;
  if (_fariEqTyped(_FARI_SCH_4, _fari_op_226, "latest")) {
    _fari_and_227 = Boolean(has_next);
  }
  const late = _fari_and_227;
  let _fari_if_228;
  if (late) {
    const _fari_op_229 = st.drop;
    const _fari_call_230 = push_tail_256(_fari_op_229, build);
    _fari_if_228 = _fari_call_230;
  } else {
    _fari_if_228 = st.drop;
  }
  const new_drop = _fari_if_228;
  let _fari_if_231;
  if (late) {
    _fari_if_231 = st.done;
  } else {
    const _fari_op_232 = st.done;
    const _fari_call_233 = push_tail_256(_fari_op_232, build);
    _fari_if_231 = _fari_call_233;
  }
  const new_done = _fari_if_231;
  let _fari_if_234;
  if (has_next) {
    const _fari_op_235 = st.next;
    const _fari_op_236 = _fariSeqGet(_fari_op_235, 0n, "option", null);
    let _fari_uwo_237;
    if (_fari_op_236 && (_fariBrandOf(_fari_op_236) === "option" || _fariBrandOf(_fari_op_236) === undefined) && _fari_op_236.tag === "some") {
      _fari_uwo_237 = _fari_op_236.value;
    } else {
      _fari_uwo_237 = 0n;
    }
    const _fari_seq_238 = [_fari_uwo_237];
    _fari_if_234 = _fari_seq_238;
  } else {
    const _fari_seq_239 = [];
    _fari_if_234 = _fari_seq_239;
  }
  const new_now = _fari_if_234;
  const _fari_call_240 = drop_first_256(st.next);
  const new_next = _fari_call_240;
  let _fari_if_241;
  if (late) {
    const _fari_op_242 = new_now;
    const _fari_op_243 = _fariSeqGet(_fari_op_242, 0n, "option", null);
    let _fari_uwo_244;
    if (_fari_op_243 && (_fariBrandOf(_fari_op_243) === "option" || _fariBrandOf(_fari_op_243) === undefined) && _fari_op_243.tag === "some") {
      _fari_uwo_244 = _fari_op_243.value;
    } else {
      _fari_uwo_244 = 0n;
    }
    const _fari_call_245 = int64_to_utf8(_fari_uwo_244);
    const now_s = _fari_call_245;
    const _fari_op_246 = build_s;
    const _fari_op_247 = _fariStrConcat("The answer for build ", _fariStrConcat(_fari_op_246, " came too late, so nobody ever sees it. Now it’s reading build ", 0, 97, "plain", null), 0, 118, "plain", null);
    const p1 = _fariStrByteSlice(_fari_op_247, 0n, 160n, 0, 160, "plain", null);
    const _fari_op_248 = p1;
    const _fari_op_249 = now_s;
    const _fari_op_250 = _fariStrConcat(_fari_op_248, _fariStrConcat(_fari_op_249, ".", 0, 33, "plain", null), 0, 193, "plain", null);
    _fari_if_241 = _fariStrByteSlice(_fari_op_250, 0n, 256n, 0, 256, "plain", null);
  } else {
    const _fari_op_251 = build_s;
    const _fari_op_252 = _fariStrConcat("Build ", _fariStrConcat(_fari_op_251, " is finished and written down.", 0, 62, "plain", null), 0, 68, "plain", null);
    const base = _fariStrByteSlice(_fari_op_252, 0n, 128n, 0, 128, "plain", null);
    let _fari_if_253;
    if (has_next) {
      const _fari_op_254 = new_now;
      const _fari_op_255 = _fariSeqGet(_fari_op_254, 0n, "option", null);
      let _fari_uwo_256;
      if (_fari_op_255 && (_fariBrandOf(_fari_op_255) === "option" || _fariBrandOf(_fari_op_255) === undefined) && _fari_op_255.tag === "some") {
        _fari_uwo_256 = _fari_op_255.value;
      } else {
        _fari_uwo_256 = 0n;
      }
      const _fari_call_257 = int64_to_utf8(_fari_uwo_256);
      const now_s_2 = _fari_call_257;
      const _fari_op_258 = base;
      const _fari_op_259 = now_s_2;
      const _fari_op_260 = _fariStrConcat(_fari_op_258, _fariStrConcat(" Now build ", _fariStrConcat(_fari_op_259, ".", 0, 33, "plain", null), 0, 44, "plain", null), 0, 172, "plain", null);
      _fari_if_253 = _fariStrByteSlice(_fari_op_260, 0n, 256n, 0, 256, "plain", null);
    } else {
      const _fari_op_261 = base;
      _fari_if_253 = _fariStrByteSlice(_fari_op_261, 0n, 256n, 0, 256, "plain", null);
    }
    _fari_if_241 = _fari_if_253;
  }
  const msg = _fari_if_241;
  const _fari_op_262 = st.rule;
  const _fari_op_263 = st.newest;
  const _fari_op_264 = new_now;
  const _fari_op_265 = new_next;
  const _fari_op_266 = new_done;
  const _fari_rec_267 = _fariBrand("record", { rule: _fari_op_262, newest: _fari_op_263, now: _fari_op_264, next: _fari_op_265, done: _fari_op_266, drop: new_drop });
  const _fari_op_268 = _fari_rec_267;
  const _fari_rec_269 = _fariBrand("record", { state: _fari_op_268, message: msg });
  return _fari_rec_269;
}

function builds_lane_slice(st, lane) {
  st = _fariValidate(_FARI_TYPES["BuildsState"], st, "st");
  lane = _fariValidate(_FARI_SCH_4, lane, "lane");
  const _fari_op_270 = lane;
  if (_fariEqTyped(_FARI_SCH_4, _fari_op_270, "next")) {
    const _fari_call_271 = slice_head6(st.next);
    return _fari_call_271;
  }
  const _fari_op_272 = lane;
  if (_fariEqTyped(_FARI_SCH_4, _fari_op_272, "now")) {
    const _fari_call_273 = slice_now_tail6(st.now);
    return _fari_call_273;
  }
  const _fari_op_274 = lane;
  if (_fariEqTyped(_FARI_SCH_4, _fari_op_274, "done")) {
    const _fari_call_275 = slice_tail6(st.done);
    return _fari_call_275;
  }
  const _fari_op_276 = lane;
  if (_fariEqTyped(_FARI_SCH_4, _fari_op_276, "drop")) {
    const _fari_call_277 = slice_tail6(st.drop);
    return _fari_call_277;
  }
  const _fari_seq_278 = [];
  return _fari_seq_278;
}

function calls_repeat_text(calls) {
  const _fari_op_279 = calls;
  if ((_fariCmpTyped(_FARI_SCH_0, _fari_op_279, 0n) <= 0)) {
    return "Shh.";
  }
  const _fari_op_280 = calls;
  let _fari_if_281;
  if ((_fariCmpTyped(_FARI_SCH_0, _fari_op_280, 18n) > 0)) {
    _fari_if_281 = 18n;
  } else {
    _fari_if_281 = calls;
  }
  const lim = _fari_if_281;
  let i = 0n;
  let acc = "";
  let _fari_rep_res_282 = null;
  let _fari_rep_brk_283 = false;
  _fari_rep_8: for (let _fari_rit_284 = 0n; _fari_rit_284 < 19n; _fari_rit_284++) {
    const prev_i = i;
    const prev_acc = acc;
    const _fari_op_285 = prev_i;
    if ((_fariCmpTyped(_FARI_SCH_0, _fari_op_285, lim) >= 0)) {
      _fari_rep_res_282 = prev_acc;
      _fari_rep_brk_283 = true;
      break _fari_rep_8;
    }
    const _fari_op_286 = prev_i;
    let _fari_if_287;
    if (_fariEqTyped(_FARI_SCH_0, _fari_op_286, 0n)) {
      _fari_if_287 = "Mom!";
    } else {
      _fari_if_287 = " Mom!";
    }
    const piece = _fari_if_287;
    const _fari_op_288 = prev_acc;
    const _fari_op_289 = _fariStrConcat(_fari_op_288, piece, 0, 136, "plain", null);
    const next_acc = _fariStrByteSlice(_fari_op_289, 0n, 128n, 0, 128, "plain", null);
    const _fari_op_290 = prev_i;
    const _fari_cont_291 = _fariIntAdd("Int64", _fari_op_290, 1n, "checked");
    const _fari_cont_292 = next_acc;
    i = _fari_cont_291;
    acc = _fari_cont_292;
    continue _fari_rep_8;
  }
  if (!_fari_rep_brk_283) _fariFail("F5-BOUND", "repeat exited after MaxIters without break value");
  return _fari_rep_res_282;
}

function calls_eyes(calls) {
  const _fari_op_293 = calls;
  let _fari_if_294;
  if ((_fariCmpTyped(_FARI_SCH_0, _fari_op_293, 0n) > 0)) {
    _fari_if_294 = "awake";
  } else {
    _fari_if_294 = "asleep";
  }
  return _fari_if_294;
}

function calls_call_her(calls) {
  calls = _fariValidate(_FARI_SCH_0, calls, "calls");
  const _fari_op_295 = calls;
  const next = _fariIntAdd("Int64", _fari_op_295, 1n, "checked");
  const _fari_op_296 = next;
  let _fari_if_297;
  if (_fariEqTyped(_FARI_SCH_0, _fari_op_296, 1n)) {
    _fari_if_297 = "One call. It will take one look.";
  } else {
    const _fari_call_298 = int64_to_utf8(next);
    const _fari_op_299 = _fari_call_298;
    const _fari_op_300 = _fariStrConcat(_fari_op_299, " calls. It will take one look.", 0, 62, "plain", null);
    _fari_if_297 = _fariStrByteSlice(_fari_op_300, 0n, 256n, 0, 256, "plain", null);
  }
  const msg = _fari_if_297;
  const _fari_op_301 = next;
  const _fari_call_302 = calls_repeat_text(next);
  const _fari_op_303 = _fari_call_302;
  const _fari_op_304 = msg;
  const _fari_call_305 = calls_eyes(next);
  const _fari_rec_306 = _fariBrand("record", { calls: _fari_op_301, repeat_text: _fari_op_303, message: _fari_op_304, eyes: _fari_call_305 });
  return _fari_rec_306;
}

function calls_let_her_look(calls) {
  calls = _fariValidate(_FARI_SCH_0, calls, "calls");
  const _fari_op_307 = calls;
  if ((_fariCmpTyped(_FARI_SCH_0, _fari_op_307, 0n) <= 0)) {
    const _fari_rec_308 = _fariBrand("record", { calls: 0n, repeat_text: "Shh.", message: "Nobody’s calling. Go on.", eyes: "asleep" });
    return _fari_rec_308;
  }
  const _fari_op_309 = calls;
  let _fari_if_310;
  if (_fariEqTyped(_FARI_SCH_0, _fari_op_309, 1n)) {
    _fari_if_310 = "once";
  } else {
    const _fari_call_311 = int64_to_utf8(calls);
    const _fari_op_312 = _fari_call_311;
    const _fari_op_313 = _fariStrConcat(_fari_op_312, " times", 0, 38, "plain", null);
    _fari_if_310 = _fariStrByteSlice(_fari_op_313, 0n, 64n, 0, 64, "plain", null);
  }
  const phrase = _fari_if_310;
  const _fari_op_314 = phrase;
  const _fari_op_315 = _fariStrConcat("You called ", _fariStrConcat(_fari_op_314, ". It took one look and saw everything that was waiting.", 0, 119, "plain", null), 0, 130, "plain", null);
  const msg = _fariStrByteSlice(_fari_op_315, 0n, 256n, 0, 256, "plain", null);
  const _fari_op_316 = msg;
  const _fari_rec_317 = _fariBrand("record", { calls: 0n, repeat_text: "Shh.", message: _fari_op_316, eyes: "asleep" });
  return _fari_rec_317;
}

function spec_calls_step_ok(calls) {
  calls = _fariValidate(_FARI_SCH_0, calls, "calls");
  const _fari_call_318 = calls_call_her(calls);
  const c = _fari_call_318;
  const _fari_call_319 = calls_let_her_look(c.calls);
  const l = _fari_call_319;
  const _fari_op_320 = c.calls;
  const _fari_op_321 = calls;
  let _fari_and_322 = false;
  if (_fariEqTyped(_FARI_SCH_0, _fari_op_320, _fariIntAdd("Int64", _fari_op_321, 1n, "checked"))) {
    const _fari_op_323 = c.eyes;
    _fari_and_322 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_323, "awake"));
  }
  let _fari_and_324 = false;
  if (_fari_and_322) {
    const _fari_op_325 = l.calls;
    _fari_and_324 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_325, 0n));
  }
  let _fari_and_326 = false;
  if (_fari_and_324) {
    const _fari_op_327 = l.eyes;
    _fari_and_326 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_327, "asleep"));
  }
  let _fari_and_328 = false;
  if (_fari_and_326) {
    const _fari_op_329 = l.repeat_text;
    _fari_and_328 = Boolean(_fariEqTyped(_FARI_SCH_5, _fari_op_329, "Shh."));
  }
  return _fari_and_328;
}

function spec_home_demo_ok() {
  const _fari_call_330 = recovery_answer_key("applied", false, false);
  const _fari_op_331 = _fari_call_330;
  const r1 = _fariEqTyped(_FARI_SCH_1, _fari_op_331, "applied");
  const _fari_call_332 = recovery_answer_key("absent", false, true);
  const _fari_op_333 = _fari_call_332;
  const r2 = _fariEqTyped(_FARI_SCH_1, _fari_op_333, "absent-hold");
  const _fari_call_334 = recovery_answer_key("absent", true, false);
  const _fari_op_335 = _fari_call_334;
  const r3 = _fariEqTyped(_FARI_SCH_1, _fari_op_335, "absent-retry");
  const _fari_call_336 = recovery_answer_key("uncertain", false, true);
  const _fari_op_337 = _fari_call_336;
  const r4 = _fariEqTyped(_FARI_SCH_1, _fari_op_337, "uncertain-shut");
  const _fari_call_338 = recovery_answer_key("uncertain", true, false);
  const _fari_op_339 = _fari_call_338;
  const r5 = _fariEqTyped(_FARI_SCH_1, _fari_op_339, "uncertain-twice");
  const _fari_call_340 = recovery_answer_key("uncertain", true, true);
  const _fari_op_341 = _fari_call_340;
  const r6 = _fariEqTyped(_FARI_SCH_1, _fari_op_341, "uncertain-retry");
  const _fari_call_342 = recovery_answer_key("pending", true, true);
  const _fari_op_343 = _fari_call_342;
  const r7 = _fariEqTyped(_FARI_SCH_1, _fari_op_343, "observe");
  const _fari_call_344 = builds_start("promise");
  const b0 = _fari_call_344;
  const _fari_call_345 = builds_arrive(b0.state);
  const b1 = _fari_call_345;
  const _fari_call_346 = builds_finish(b1.state);
  const b2 = _fari_call_346;
  const _fari_call_347 = builds_start("latest");
  const l0 = _fari_call_347;
  const _fari_call_348 = builds_arrive(l0.state);
  const l1 = _fari_call_348;
  const _fari_call_349 = builds_finish(l1.state);
  const l2 = _fari_call_349;
  const _fari_call_350 = builds_finish(l2.state);
  const l3 = _fari_call_350;
  const _fari_call_351 = builds_finish(l3.state);
  const l4 = _fari_call_351;
  const _fari_call_352 = builds_arrive(l4.state);
  const l5 = _fari_call_352;
  const _fari_call_353 = calls_call_her(0n);
  const c0 = _fari_call_353;
  const _fari_call_354 = calls_call_her(7n);
  const c1 = _fari_call_354;
  const _fari_call_355 = calls_let_her_look(1n);
  const c2 = _fari_call_355;
  const _fari_call_356 = calls_let_her_look(0n);
  const c3 = _fari_call_356;
  const _fari_call_357 = calls_call_her(25n);
  const c4 = _fari_call_357;
  const _fari_op_358 = b1.state;
  const _fari_call_359 = builds_lane_slice(_fari_op_358, "next");
  const _fari_op_360 = BigInt(_fari_call_359.length);
  let _fari_and_361 = false;
  if (_fariEqTyped(_FARI_SCH_3, _fari_op_360, 3n)) {
    const _fari_op_362 = b2.state;
    const _fari_call_363 = builds_lane_slice(_fari_op_362, "done");
    const _fari_op_364 = BigInt(_fari_call_363.length);
    _fari_and_361 = Boolean(_fariEqTyped(_FARI_SCH_3, _fari_op_364, 1n));
  }
  const b_ok = _fari_and_361;
  const _fari_op_365 = l1.state;
  const _fari_call_366 = builds_lane_slice(_fari_op_365, "drop");
  const _fari_op_367 = BigInt(_fari_call_366.length);
  let _fari_and_368 = false;
  if (_fariEqTyped(_FARI_SCH_3, _fari_op_367, 2n)) {
    const _fari_op_369 = l2.state;
    const _fari_call_370 = builds_lane_slice(_fari_op_369, "drop");
    const _fari_op_371 = BigInt(_fari_call_370.length);
    _fari_and_368 = Boolean(_fariEqTyped(_FARI_SCH_3, _fari_op_371, 3n));
  }
  let _fari_and_372 = false;
  if (_fari_and_368) {
    const _fari_op_373 = l3.state;
    const _fari_call_374 = builds_lane_slice(_fari_op_373, "done");
    const _fari_op_375 = BigInt(_fari_call_374.length);
    _fari_and_372 = Boolean(_fariEqTyped(_FARI_SCH_3, _fari_op_375, 1n));
  }
  let _fari_and_376 = false;
  if (_fari_and_372) {
    const _fari_op_377 = l5.state;
    const _fari_call_378 = builds_lane_slice(_fari_op_377, "now");
    const _fari_op_379 = BigInt(_fari_call_378.length);
    _fari_and_376 = Boolean(_fariEqTyped(_FARI_SCH_3, _fari_op_379, 1n));
  }
  const l_ok = _fari_and_376;
  const _fari_op_380 = c0.calls;
  let _fari_and_381 = false;
  if (_fariEqTyped(_FARI_SCH_0, _fari_op_380, 1n)) {
    const _fari_op_382 = c0.repeat_text;
    _fari_and_381 = Boolean(_fariEqTyped(_FARI_SCH_5, _fari_op_382, "Mom!"));
  }
  let _fari_and_383 = false;
  if (_fari_and_381) {
    const _fari_op_384 = c1.calls;
    _fari_and_383 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_384, 8n));
  }
  let _fari_and_385 = false;
  if (_fari_and_383) {
    const _fari_op_386 = c2.calls;
    _fari_and_385 = Boolean(_fariEqTyped(_FARI_SCH_0, _fari_op_386, 0n));
  }
  let _fari_and_387 = false;
  if (_fari_and_385) {
    const _fari_op_388 = c2.eyes;
    _fari_and_387 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_388, "asleep"));
  }
  let _fari_and_389 = false;
  if (_fari_and_387) {
    const _fari_op_390 = c3.message;
    _fari_and_389 = Boolean(_fariEqTyped(_FARI_SCH_6, _fari_op_390, "Nobody’s calling. Go on."));
  }
  let _fari_and_391 = false;
  if (_fari_and_389) {
    const _fari_op_392 = c4.eyes;
    _fari_and_391 = Boolean(_fariEqTyped(_FARI_SCH_4, _fari_op_392, "awake"));
  }
  const c_ok = _fari_and_391;
  let _fari_and_393 = false;
  if (r1) {
    _fari_and_393 = Boolean(r2);
  }
  let _fari_and_394 = false;
  if (_fari_and_393) {
    _fari_and_394 = Boolean(r3);
  }
  let _fari_and_395 = false;
  if (_fari_and_394) {
    _fari_and_395 = Boolean(r4);
  }
  let _fari_and_396 = false;
  if (_fari_and_395) {
    _fari_and_396 = Boolean(r5);
  }
  let _fari_and_397 = false;
  if (_fari_and_396) {
    _fari_and_397 = Boolean(r6);
  }
  let _fari_and_398 = false;
  if (_fari_and_397) {
    _fari_and_398 = Boolean(r7);
  }
  let _fari_and_399 = false;
  if (_fari_and_398) {
    _fari_and_399 = Boolean(b_ok);
  }
  let _fari_and_400 = false;
  if (_fari_and_399) {
    _fari_and_400 = Boolean(l_ok);
  }
  let _fari_and_401 = false;
  if (_fari_and_400) {
    _fari_and_401 = Boolean(c_ok);
  }
  return _fari_and_401;
}


globalScope["__materHomeDemo"] = Object.freeze({
  FariRuntimeError,
  recovery_answer_key,
  builds_start,
  builds_arrive,
  builds_finish,
  builds_lane_slice,
  calls_call_her,
  calls_let_her_look,
});
})(typeof globalThis !== 'undefined' ? globalThis : this);
/* END faric app */
/* The homepage demos: a lost reply, builds that keep arriving, and “Mom!”.
   Logic is compiled from home_demo.fari; this tail binds only DOM elements. */
(function () {
  "use strict";
  var D = globalThis.__materHomeDemo;
  var all = window.mater.all, choose = window.mater.choose;
  function at(id) { return document.getElementById(id); }
  function say(id, text) { at(id).textContent = text; }

  /* 1. What’s the matter? Table verified by main_test.go against effect.Recover. */
  var ANSWERS = {
    applied: ["applied", "applied", "applied", "applied"],
    rejected: ["rejected", "rejected", "rejected", "rejected"],
    pending: ["observe", "observe", "observe", "observe"],
    absent: ["absent-hold", "absent-hold", "absent-retry", "absent-retry"],
    uncertain: ["uncertain-shut", "uncertain-shut", "uncertain-twice", "uncertain-retry"]
  };
  var found = "uncertain";

  function answer() {
    var key = D.recovery_answer_key(found, at("may-send").checked, at("spots-duplicates").checked);
    var view = document.querySelector('[data-answer-view="' + key + '"]');
    choose("find", found);
    choose("answer", key);
    choose("plant", view.getAttribute("data-plant"));
    say("answer-code", view.getAttribute("data-code"));
  }

  all("button[data-find]").forEach(function (button) {
    button.addEventListener("click", function () { found = button.getAttribute("data-find"); answer(); });
  });
  at("may-send").addEventListener("change", answer);
  at("spots-duplicates").addEventListener("change", answer);

  /* 2. Does it still matter? */
  var builds;
  function applyBuildStep(step) {
    builds = step.state;
    say("build-says", step.message);
    choose("rule", builds.rule);
    all("[data-lane]").forEach(function (lane) {
      var name = lane.getAttribute("data-lane");
      var shown = D.builds_lane_slice(builds, name);
      all('[data-lane="' + name + '"] .tg').forEach(function (tag) { tag.remove(); });
      shown.forEach(function (build) {
        var tag = at("build-tag").content.cloneNode(true);
        tag.querySelector("text").textContent = String(build);
        lane.insertBefore(tag, lane.querySelector(".small"));
      });
      lane.querySelector(".small").hidden = shown.length > 0;
    });
  }

  all("button[data-rule]").forEach(function (button) {
    button.addEventListener("click", function () { applyBuildStep(D.builds_start(button.getAttribute("data-rule"))); });
  });
  at("build-arrives").addEventListener("click", function () { applyBuildStep(D.builds_arrive(builds)); });
  at("build-finish").addEventListener("click", function () { applyBuildStep(D.builds_finish(builds)); });
  at("build-again").addEventListener("click", function () { applyBuildStep(D.builds_start(builds.rule)); });
  applyBuildStep(D.builds_start("promise"));

  /* 3. I heard you the first time. */
  var calls = 7n;
  function applyCallsStep(step) {
    calls = step.calls;
    say("calls", step.repeat_text);
    say("call-says", step.message);
    choose("eyes", step.eyes);
  }
  at("call-her").addEventListener("click", function () { applyCallsStep(D.calls_call_her(calls)); });
  at("let-her-look").addEventListener("click", function () { applyCallsStep(D.calls_let_her_look(calls)); });
})();
