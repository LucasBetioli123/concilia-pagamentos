// Faz o papel do serviço no navegador, para a tela funcionar no GitHub Pages sem servidor.
// Mesmas regras de Conciliacao.java; os dados ficam nesta aba.
function criarServico(novoId = () => crypto.randomUUID()) {
  const linhas = new Map(), vistos = new Set();
  const centavos = v => Math.round(Number(v) * 100);
  const valido = v => /^\d{1,12}(\.\d{1,2})?$/.test(String(v)) && centavos(v) > 0;
  const recusa = { status: 400, body: { status: 400 } };

  function situacao({ pedido, pago, pagamentos }) {
    if (pedido == null) return pagamentos ? "PAGAMENTO_SEM_PEDIDO" : "AGUARDANDO_PAGAMENTO";
    if (!pagamentos) return "AGUARDANDO_PAGAMENTO";
    return pago === pedido ? "CONCILIADO" : pago < pedido ? "PAGAMENTO_PARCIAL" : "DIVERGENTE";
  }
  function registrar(id, mudar) {
    const linha = linhas.get(id) ?? { pedido: null, pago: 0, pagamentos: 0 };
    mudar(linha);
    linhas.delete(id); linhas.set(id, linha); // a mais recente fica por último
  }

  return (url, corpo) => {
    if (url === "/conciliacoes") return { status: 200, body: [...linhas].reverse().slice(0, 100).map(([pedidoId, l]) => ({
      pedidoId, valorPedido: l.pedido == null ? null : l.pedido / 100, valorPago: l.pago / 100, pagamentos: l.pagamentos, status: situacao(l) })) };
    if (url === "/pedidos") {
      if (!corpo.clienteId?.trim() || corpo.clienteId.length > 80 || !valido(corpo.valor)) return recusa;
      const id = novoId();
      registrar(id, l => { l.pedido = centavos(corpo.valor); });
      return { status: 201, body: { id, clienteId: corpo.clienteId, valor: Number(corpo.valor) } };
    }
    if (url === "/pagamentos") {
      if (!corpo.pagamentoId?.trim() || !corpo.pedidoId || !valido(corpo.valor)) return recusa;
      if (!vistos.has(corpo.pagamentoId)) { // o gateway repete avisos: cada pagamento conta uma vez
        vistos.add(corpo.pagamentoId);
        registrar(corpo.pedidoId, l => { l.pago += centavos(corpo.valor); l.pagamentos++; });
      }
      return { status: 202, body: { pagamentoId: corpo.pagamentoId } };
    }
    return { status: 404, body: {} };
  };
}

if (typeof window === "undefined") module.exports = { criarServico };
else {
  const servico = criarServico();
  const pedido = (clienteId, valor, ...pagos) => {
    const { id } = servico("/pedidos", { clienteId, valor }).body;
    pagos.forEach((v, i) => servico("/pagamentos", { pagamentoId: `${id}-${i}`, pedidoId: id, valor: v }));
  };
  pedido("Livraria Horizonte", "89.90", "89.90");
  pedido("Oficina Teixeira", "1240.00", "1240.00");
  pedido("Padaria do Largo", "310.50", "310.50");
  servico("/pagamentos", { pagamentoId: "avulso", pedidoId: crypto.randomUUID(), valor: "75.00" });
  pedido("Estúdio Maré", "600.00", "350.00");
  pedido("Mercado Aurora", "430.00", "430.00", "430.00");
  pedido("Ateliê Buriti", "980.00");
  window.fetch = async (url, init = {}) => {
    await new Promise(r => setTimeout(r, 80));
    const { status, body } = servico(url, init.body && JSON.parse(init.body));
    return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
  };
  addEventListener("DOMContentLoaded", () => document.body.insertAdjacentHTML("afterbegin",
    `<p style="margin:0;padding:9px max(4vw,16px);background:#e9ebfb;color:#11163a;font-size:15px">Demonstração no navegador: um script faz o papel do serviço e do Kafka, com as mesmas regras.
    <a href="https://github.com/LucasBetioli123/concilia-pagamentos" style="color:#2233c9;font-weight:600">Ver o código real</a></p>`));
}
