import { channel, workflow } from 'nextflow-typescript';

export default workflow('orders', { multiplier: 2 }, ({ process, params }) => {
  const prices = channel.of(12, 18, 25);
  const totals = process('MULTIPLY', channel.zip(prices, channel.value(params.multiplier)), {
    fair: true,
    run: ({ input: [price, units] }) => price * units,
  });

  const { large, small } = totals.branch({
    large: (value) => value >= 30,
    small: () => true,
  });
  return { large, small, total: totals.sum() };
});
