require 'minitest/autorun'
require 'minitest/spec'

describe 'lhm-teak gemspec' do
  root = File.expand_path('../..', __dir__)
  spec = Dir.chdir(root) { Gem::Specification.load(File.join(root, 'lhm.gemspec')) }

  it 'loads' do
    refute_nil spec
  end

  it 'ships no symlinks' do
    links = Dir.chdir(root) { spec.files.select { |f| File.symlink?(f) } }
    assert_empty links
  end

  it 'ships nothing from .claude or script' do
    assert_empty spec.files.grep(%r{\A(\.claude|script)/})
  end
end
