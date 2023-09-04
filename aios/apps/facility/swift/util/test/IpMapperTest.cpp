#include "swift/util/IpMapper.h"

#include <iosfwd>
#include <string>
#include <unordered_map>

#include "unittest/unittest.h"

using namespace std;
using namespace testing;

namespace swift {
namespace util {

class IpMapperTest : public TESTBASE {
public:
    void setUp();
    void tearDown();
};

void IpMapperTest::setUp() {}

void IpMapperTest::tearDown() {}

TEST_F(IpMapperTest, testSimple) {
    unordered_map<string, string> ipMap = {{"192.0.2", "site-a"}, {"198.51.100", "site-b"}};
    IpMapper ipMapper(ipMap);
    ASSERT_EQ("site-a", ipMapper.mapIp("192.0.2.20"));
    ASSERT_EQ("site-a", ipMapper.mapIp("192.0.2.20:1000"));
    ASSERT_EQ("site-b", ipMapper.mapIp("198.51.100.20:1000"));
    ASSERT_EQ("unknown", ipMapper.mapIp("203.0.113.20"));
    ASSERT_EQ("unknown", ipMapper.mapIp(""));
    ASSERT_EQ("unknown", ipMapper.mapIp("."));
}

}; // namespace util
}; // namespace swift
