class Fons < Formula
  desc "Query anything, from one binary: files, Postgres, MySQL, Redshift, Trino and more"
  homepage "https://github.com/Meerkatia/fons"
  version "0.8.0"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/Meerkatia/fons/releases/download/v0.8.0/fons_0.8.0_darwin_arm64.tar.gz"
      sha256 "0b46469d3ef33c1eaddd0435bde5df5cee38a6691d9b95567136a655e876badd"
    end
    on_intel do
      url "https://github.com/Meerkatia/fons/releases/download/v0.8.0/fons_0.8.0_darwin_amd64.tar.gz"
      sha256 "f3b713bfc1489068dd9b2fc184f78a183aa6e99aa9582250f285508feed0cfba"
    end
  end

  on_linux do
    on_arm do
      url "https://github.com/Meerkatia/fons/releases/download/v0.8.0/fons_0.8.0_linux_arm64.tar.gz"
      sha256 "9aea631972901acb5ac03fe016d680d2a588f1a7357654e3b51652821600ee11"
    end
    on_intel do
      url "https://github.com/Meerkatia/fons/releases/download/v0.8.0/fons_0.8.0_linux_amd64.tar.gz"
      sha256 "810f2bf455b36b2fec8f9c54d8afb63b139264e4ccc06c8f2dbdd13e7c80ad9e"
    end
  end

  def install
    bin.install "fons"
    bin.install "fons-snowflake"
    bin.install "fons-spark"
  end

  test do
    assert_match version.to_s, shell_output("#{bin}/fons version")
  end
end
