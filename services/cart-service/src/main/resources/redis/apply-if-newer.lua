-- Atualiza campos de uma linha do carrinho só se a versão do produto for mais nova.
-- KEYS[1] = cart:<customerId>; ARGV[1] = productId; ARGV[2] = versão; ARGV[3..] = pares campo/valor
-- Retorno: 1 aplicado, 0 versão velha ou repetida (no-op), -1 linha não existe mais
local key, pid, version = KEYS[1], ARGV[1], tonumber(ARGV[2])
if redis.call('HEXISTS', key, pid .. ':qty') == 0 then return -1 end
local current = tonumber(redis.call('HGET', key, pid .. ':ver') or '-1')
if version <= current then return 0 end
redis.call('HSET', key, pid .. ':ver', ARGV[2])
for i = 3, #ARGV, 2 do redis.call('HSET', key, pid .. ':' .. ARGV[i], ARGV[i + 1]) end
return 1
