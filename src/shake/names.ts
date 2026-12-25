// Player names, made up by the server: no player types anything that others see.
const ADJECTIVES = [
  'Brave',
  'Calm',
  'Clever',
  'Swift',
  'Lucky',
  'Mighty',
  'Quiet',
  'Sunny',
  'Witty',
  'Bold',
  'Gentle',
  'Happy',
  'Jolly',
  'Nimble',
  'Proud',
  'Rapid',
  'Steady',
  'Tiny',
  'Wild',
  'Zesty',
];
const ANIMALS = [
  'Gecko',
  'Tapir',
  'Hornbill',
  'Komodo',
  'Orangutan',
  'Pangolin',
  'Tarsier',
  'Otter',
  'Heron',
  'Macaque',
  'Kingfisher',
  'Civet',
  'Gibbon',
  'Mantis',
  'Turtle',
  'Cobra',
  'Eagle',
  'Dolphin',
  'Squirrel',
  'Kancil',
];

export function randomName(random = Math.random): string {
  const pick = <T>(list: T[]) => list[Math.floor(random() * list.length)];
  return `${pick(ADJECTIVES)} ${pick(ANIMALS)} ${Math.floor(random() * 90) + 10}`;
}
