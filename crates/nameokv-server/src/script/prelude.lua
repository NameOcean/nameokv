-- Runs once per Lua state, with the full standard library, before any
-- user script. It builds the sandbox user scripts run in, and the redis,
-- cjson, cmsgpack and bit libraries on top of `native` (Rust functions).
-- Returns the runner, the script environment and the per-call slot.
local native = ...
local G = _G
local getinfo, setfenv = debug.getinfo, setfenv
local error, type, tostring, select = error, type, tostring, select
local rawget, rawset, setmetatable = rawget, rawset, setmetatable
local loadstring, load, xpcall, ipairs = loadstring, load, xpcall, ipairs

---------------------------------------------------------------- redis
-- `redis.call`, `redis.pcall` and `redis.acl_check_cmd` are set from Rust for each script run.
local redis = {}
function redis.error_reply(e)
  if type(e) ~= 'string' then error('wrong number or type of arguments', 0) end
  -- Its first word is the error code; a single word gets ERR.
  if e:sub(1, 1) == '-' then e = e:sub(2) end
  if e:find(' ', 1, true) then return {err = e} end
  return {err = 'ERR ' .. e}
end
function redis.status_reply(s)
  if type(s) ~= 'string' then error('wrong number or type of arguments', 0) end
  return {ok = s}
end
redis.sha1hex = native.sha1hex
function redis.log(level, ...)
  if select('#', ...) < 1 then error('redis.log() requires two arguments or more.', 0) end
  if type(level) ~= 'number' then error('First argument must be a number (log level).', 0) end
  local parts = {}
  for i = 1, select('#', ...) do parts[i] = tostring((select(i, ...))) end
  native.log(level, table.concat(parts, ' '))
end
function redis.setresp(v)
  if v ~= 2 and v ~= 3 then error('RESP version must be 2 or 3.', 0) end
  native.setresp(v)
end
function redis.set_repl(_) end
function redis.replicate_commands() return true end
function redis.breakpoint() return false end
function redis.debug() end
redis.LOG_DEBUG, redis.LOG_VERBOSE, redis.LOG_NOTICE, redis.LOG_WARNING = 0, 1, 2, 3
redis.REPL_NONE, redis.REPL_AOF, redis.REPL_SLAVE, redis.REPL_REPLICA, redis.REPL_ALL = 0, 1, 2, 2, 3
redis.REDIS_VERSION, redis.REDIS_VERSION_NUM = native.version, native.version_num
G.redis = redis
G.server = redis

---------------------------------------------------------------- libraries
-- Native (Rust) functions, so a `return cjson.decode(x)` tail call keeps
-- the caller's frame for error positions, as with the C originals.
G.cjson = {encode = native.cjson_encode, decode = native.cjson_decode, null = native.null}
G.cmsgpack = {pack = native.msgpack_pack, unpack = native.msgpack_unpack}
G.bit = native.bit
G.struct = native.struct

---------------------------------------------------------------- sandbox
for _, name in ipairs({'io', 'require', 'dofile', 'loadfile', 'print', 'setfenv',
                       'getfenv', 'module', 'newproxy', 'debug', 'package'}) do
  G[name] = nil
end
G.os = {clock = os.clock}

local protected = setmetatable({}, {__mode = 'k'})
local function readonly() error('Attempt to modify a readonly table', 2) end
local function protect(t)
  local proxy = setmetatable({}, {__index = t, __newindex = readonly, __metatable = false})
  protected[proxy] = true
  return proxy
end
for _, name in ipairs({'string', 'math', 'table', 'coroutine', 'os', 'redis',
                       'cjson', 'cmsgpack', 'bit', 'struct'}) do
  G[name] = protect(G[name])
end
G.server = G.redis
getmetatable('').__metatable = G.string

-- Scripts see the globals through `env`: reads fall through to them
-- (and fail loudly for names that don't exist), writes are refused.
local env = protect(G)
G._G = env
setmetatable(G, {__index = function(_, k)
  error("Script attempted to access nonexistent global variable '" .. tostring(k) .. "'", 2)
end})
G.rawset = function(t, k, v)
  if protected[t] then error('Attempt to modify a readonly table', 0) end
  return rawset(t, k, v)
end
G.setmetatable = function(t, mt)
  if protected[t] then error('Attempt to modify a readonly table', 0) end
  return setmetatable(t, mt)
end
G.loadstring = function(s, name)
  local f, e = loadstring(s, name)
  if f then setfenv(f, env) end
  return f, e
end
G.load = function(f, name)
  local g, e = load(f, name)
  if g then setfenv(g, env) end
  return g, e
end

-- Turns any error into {err = ..., source = ..., line = ...}, with the
-- position of the innermost user script frame.
local unwrap = native.unwrap
local function handler(e)
  local where
  for level = 2, 50 do
    local info = getinfo(level, 'Sl')
    if not info then break end
    if info.source == '@user_script' then where = info break end
  end
  -- Errors raised by native functions say how to report them.
  local kind, msg = unwrap(e)
  if kind == 'table' then
    e = {err = msg}
  elseif kind == 'counted' then
    e = {err = msg, ignore_error_stats_update = true}
  elseif kind == 'pos' then
    local at = where and (where.short_src .. ':' .. where.currentline .. ': ') or ''
    e = {err = 'ERR ' .. at .. msg}
  elseif kind == 'plain' then
    e = {err = 'ERR ' .. msg}
  elseif type(e) ~= 'table' then
    e = {err = 'ERR ' .. tostring(e)}
  elseif type(rawget(e, 'err')) ~= 'string' then
    e = {err = 'ERR unknown error'}
  end
  if where then
    rawset(e, 'source', where.source)
    rawset(e, 'line', where.currentline)
  end
  return e
end

local function run(f)
  return xpcall(f, handler)
end

return run, env, redis
