const test = require("node:test");
const assert = require("node:assert/strict");
const { criarServico } = require("./demo.js");

function comPedido(valor) {
  const s = criarServico(() => "p1");
  s("/pedidos", { clienteId: "Loja", valor });
  return { pagar: (pagamentoId, v) => s("/pagamentos", { pagamentoId, pedidoId: "p1", valor: v }).status, ver: () => s("/conciliacoes").body[0], s };
}

test("pagamento repetido conta uma vez; outra cobrança vira divergência", () => {
  const { pagar, ver } = comPedido("100.10");
  assert.equal(ver().status, "AGUARDANDO_PAGAMENTO");
  pagar("a", "50.05"); assert.equal(ver().status, "PAGAMENTO_PARCIAL");
  pagar("a", "50.05"); assert.equal(ver().valorPago, 50.05);
  pagar("b", "50.05"); assert.equal(ver().status, "CONCILIADO");
  pagar("c", "0.01"); assert.equal(ver().status, "DIVERGENTE");
});

test("pagamento sem pedido aparece como tal", () => {
  const s = criarServico();
  s("/pagamentos", { pagamentoId: "x", pedidoId: "nao-existe", valor: "10" });
  assert.equal(s("/conciliacoes").body[0].status, "PAGAMENTO_SEM_PEDIDO");
});

test("valor inválido é recusado", () => {
  const { pagar } = comPedido("10");
  for (const v of ["0", "-1", "1.234", "", "abc"]) assert.equal(pagar("z" + v, v), 400);
  assert.equal(criarServico()("/pedidos", { clienteId: " ", valor: "10" }).status, 400);
});
