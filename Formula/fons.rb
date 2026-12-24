class Fons < Formula
  desc "Query anything, from one binary: files, Postgres, MySQL, Redshift, Trino and more"
  homepage "https://github.com/Meerkatia/fons"
  version "0.7.0"
  license "Apache-2.0"

  on_macos do
    on_arm do
      url "https://github.com/Meerkatia/fons/releases/download/v0.7.0/fons_0.7.0_darwin_arm64.tar.gz"
      sha256 "dc285e0fdd07680cb00c5255643348c7cbcc24ef81d65da1fd197906fe3bb3b1"
    end
    on_intel do
      url "https://github.com/Meerkatia/fons/releases/download/v0.7.0/fons_0.7.0_darwin_amd64.tar.gz"
      sha256 "865dcb58beee760a2892047c5f3408fed684f531de12f75e59e638e8e3a4c542"
    end
  end

  on_linux do
    on_arm do
      url "https://github.com/Meerkatia/fons/releases/download/v0.7.0/fons_0.7.0_linux_arm64.tar.gz"
      sha256 "ccdb14f56c048c045afc31942d0d589e388d9a9120b9ff2ec99b7fce680e3a27"
    end
    on_intel do
      url "https://github.com/Meerkatia/fons/releases/download/v0.7.0/fons_0.7.0_linux_amd64.tar.gz"
      sha256 "80474ae34518bd43d8cb4c60ce752caf7155eb9354512b9f5ced867bc1bcdab6"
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
