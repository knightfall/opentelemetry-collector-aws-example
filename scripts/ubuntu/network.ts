import type { Instance } from '@aws-sdk/client-ec2';
import type { HostPolicy } from './contract.js';

// Compare the actual attachment and each private address. A launch template
// reference on the instance alone cannot establish the current bindings.
export function matchesNetwork(instance: Instance, network: HostPolicy['network']): boolean {
  const primary = instance.NetworkInterfaces?.[0];
  const address = primary?.PrivateIpAddresses?.[0];
  return !!(
    network?.securityGroupId &&
    network.instanceProfileArn &&
    instance.IamInstanceProfile?.Arn === network.instanceProfileArn &&
    instance.MetadataOptions?.HttpTokens === 'required' &&
    instance.MetadataOptions.HttpPutResponseHopLimit === 1 &&
    instance.SubnetId &&
    network.subnetIds.includes(instance.SubnetId) &&
    !instance.PublicIpAddress &&
    !instance.Ipv6Address &&
    instance.SecurityGroups?.length === 1 &&
    instance.SecurityGroups[0]?.GroupId === network.securityGroupId &&
    instance.NetworkInterfaces?.length === 1 &&
    primary?.Attachment?.DeviceIndex === 0 &&
    primary.Attachment.Status === 'attached' &&
    primary.SubnetId === instance.SubnetId &&
    primary.Groups?.length === 1 &&
    primary.Groups[0]?.GroupId === network.securityGroupId &&
    !primary.Association &&
    !primary.Ipv6Addresses?.length &&
    !primary.Ipv6Prefixes?.length &&
    !primary.Ipv4Prefixes?.length &&
    primary.PrivateIpAddresses?.length === 1 &&
    address?.Primary === true &&
    !address.Association &&
    !!instance.PrivateIpAddress &&
    primary.PrivateIpAddress === instance.PrivateIpAddress &&
    address.PrivateIpAddress === instance.PrivateIpAddress
  );
}
